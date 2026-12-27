"""A small Amazon States Language interpreter for LOCAL testing only.

It executes the real statemachine/*.asl.json files against local Python
handlers and a moto-mocked DynamoDB, so the workflow wiring (paths,
Parameters, ResultSelector, Choice rules, Map/Parallel, Retry/Catch) can be
checked without deploying. It supports only the subset of ASL used by this
project; AWS Step Functions remains the reference implementation.
"""
import copy
import json
import re
import time
import uuid
from datetime import datetime, timezone

_TOKEN = re.compile(r"\.([A-Za-z0-9_\-]+)|\[(\d+)\]")


class StatesError(Exception):
    def __init__(self, error, cause=""):
        super().__init__(f"{error}: {cause}")
        self.error, self.cause = error, cause


def get_path(data, path, ctx):
    if path.startswith("$$"):
        data, path = ctx, path[1:]
    if path == "$":
        return data
    cur = data
    for name, index in _TOKEN.findall(path[1:]):
        try:
            cur = cur[int(index)] if index else cur[name]
        except (KeyError, IndexError, TypeError):
            raise StatesError("States.Runtime", f"Invalid path {path}")
    return cur


def resolve_params(template, data, ctx):
    if isinstance(template, dict):
        out = {}
        for key, value in template.items():
            if key.endswith(".$"):
                out[key[:-2]] = get_path(data, value, ctx)
            else:
                out[key] = resolve_params(value, data, ctx)
        return out
    if isinstance(template, list):
        return [resolve_params(v, data, ctx) for v in template]
    return template


def set_result(data, result_path, result):
    if result_path is None:
        return data
    if result_path == "$":
        return result
    data = copy.deepcopy(data)
    keys = [k for k, _ in _TOKEN.findall(result_path[1:])]
    cur = data
    for k in keys[:-1]:
        cur = cur.setdefault(k, {})
    cur[keys[-1]] = result
    return data


def _matches(errors, name):
    return "States.ALL" in errors or name in errors


class Interpreter:
    def __init__(self, definition, resources, trace=None, retry_sleep=0.0):
        """resources: {resource_string: callable(input) -> output}
        retry_sleep: seconds slept per second of IntervalSeconds (0 = no waiting),
        used by concurrency tests so that a waiting execution really waits."""
        self.definition = definition
        self.resources = resources
        self.trace = trace if trace is not None else []
        self.retry_sleep = retry_sleep

    def run(self, data, ctx=None):
        # Every execution gets a unique id, as in AWS (the idempotency claim relies on it).
        ctx = ctx or {"Execution": {"Id": f"arn:local:states:execution:{uuid.uuid4()}"}, "State": {}}
        try:
            output, end = self._run_machine(self.definition, data, ctx)
            return {"status": "SUCCEEDED" if end != "FAIL" else "FAILED", "output": output, "trace": self.trace}
        except StatesError as exc:
            return {"status": "FAILED", "error": exc.error, "cause": exc.cause, "trace": self.trace}

    def _run_machine(self, machine, data, ctx):
        name = machine["StartAt"]
        while True:
            state = machine["States"][name]
            self.trace.append(name)
            ctx = {**ctx, "State": {"Name": name, "EnteredTime": datetime.now(timezone.utc).isoformat(),
                                    "RetryCount": 0}}
            kind = state["Type"]
            if kind == "Succeed":
                return data, name
            if kind == "Fail":
                error = get_path(data, state["ErrorPath"], ctx) if "ErrorPath" in state else state.get("Error")
                cause = get_path(data, state["CausePath"], ctx) if "CausePath" in state else state.get("Cause")
                raise StatesError(error, cause)
            if kind == "Choice":
                name = self._choose(state, data, ctx)
                continue
            if kind == "Pass":
                result = resolve_params(state["Parameters"], data, ctx) if "Parameters" in state \
                    else state.get("Result", data)
                data = set_result(data, state.get("ResultPath", "$"), result)
            else:
                try:
                    data = self._execute_with_retry(state, data, ctx)
                except StatesError as exc:
                    catcher = next((c for c in state.get("Catch", []) if _matches(c["ErrorEquals"], exc.error)), None)
                    if not catcher:
                        raise
                    self.trace.append(f"{name}:caught:{exc.error}")
                    data = set_result(data, catcher.get("ResultPath", "$"), {"Error": exc.error, "Cause": exc.cause})
                    name = catcher["Next"]
                    continue
            if state.get("End"):
                return data, name
            name = state["Next"]

    def _execute_with_retry(self, state, data, ctx):
        attempts = {}
        retry_count = 0
        while True:
            try:
                ctx = {**ctx, "State": {**ctx["State"], "RetryCount": retry_count}}
                result = self._execute(state, data, ctx)
                if "ResultSelector" in state:
                    result = resolve_params(state["ResultSelector"], result, ctx)
                return set_result(data, state.get("ResultPath", "$"), result)
            except StatesError as exc:
                retrier = next((i for i, r in enumerate(state.get("Retry", []))
                                if _matches(r["ErrorEquals"], exc.error)), None)
                if retrier is None:
                    raise
                attempts[retrier] = attempts.get(retrier, 0) + 1
                if attempts[retrier] > state["Retry"][retrier].get("MaxAttempts", 3):
                    raise
                retry_count += 1
                self.trace.append(f"{ctx['State']['Name']}:retry:{exc.error}")
                if self.retry_sleep:
                    r = state["Retry"][retrier]
                    delay = r.get("IntervalSeconds", 1) * r.get("BackoffRate", 2.0) ** (attempts[retrier] - 1)
                    time.sleep(min(delay, r.get("MaxDelaySeconds", delay)) * self.retry_sleep)

    def _execute(self, state, data, ctx):
        kind = state["Type"]
        if kind == "Task":
            payload = resolve_params(state["Parameters"], data, ctx) if "Parameters" in state else data
            fn = self.resources[state["Resource"]]
            try:
                return json.loads(json.dumps(fn(copy.deepcopy(payload)), default=str))
            except StatesError:
                raise
            except Exception as exc:  # mimic Lambda error propagation
                raise StatesError(type(exc).__name__,
                                  json.dumps({"errorMessage": str(exc), "errorType": type(exc).__name__}))
        if kind == "Parallel":
            return [self._run_machine(branch, copy.deepcopy(data), ctx)[0] for branch in state["Branches"]]
        if kind == "Map":
            items = get_path(data, state["ItemsPath"], ctx) if "ItemsPath" in state else data
            results = []
            for index, item in enumerate(items):
                map_ctx = {**ctx, "Map": {"Item": {"Index": index, "Value": item}}}
                item_input = resolve_params(state["ItemSelector"], data, map_ctx) if "ItemSelector" in state else item
                output, _ = self._run_machine(state["ItemProcessor"], item_input, map_ctx)
                results.append(output)
            return results
        raise StatesError("States.Runtime", f"Unsupported state type {kind}")

    def _choose(self, state, data, ctx):
        for rule in state["Choices"]:
            if self._eval(rule, data, ctx):
                return rule["Next"]
        if "Default" not in state:
            raise StatesError("States.NoChoiceMatched", "")
        return state["Default"]

    def _eval(self, rule, data, ctx):
        if "And" in rule:
            return all(self._eval(r, data, ctx) for r in rule["And"])
        if "Or" in rule:
            return any(self._eval(r, data, ctx) for r in rule["Or"])
        if "Not" in rule:
            return not self._eval(rule["Not"], data, ctx)
        if "IsPresent" in rule:
            try:
                get_path(data, rule["Variable"], ctx)
                present = True
            except StatesError:
                present = False
            return present == rule["IsPresent"]
        value = get_path(data, rule["Variable"], ctx)
        if "BooleanEquals" in rule:
            return value is rule["BooleanEquals"]
        if "StringEquals" in rule:
            return value == rule["StringEquals"]
        raise StatesError("States.Runtime", f"Unsupported choice rule {rule}")
