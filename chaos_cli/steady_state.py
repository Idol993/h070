"""Steady state assertion validation module."""
from __future__ import annotations

import json
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple, Union

import requests
from jsonpath_ng import parse as jsonpath_parse

from .logger import get_logger
from .types import (
    AssertionResult,
    SteadyStateAssertion,
    SteadyStateCheckResult,
)

logger = get_logger(__name__)


class ThresholdComparator:
    """Compares actual values against threshold conditions."""

    @staticmethod
    def compare(
        actual: Any,
        threshold: Dict[str, Any],
    ) -> Tuple[bool, str]:
        """Compare actual value against threshold.

        Supported operators:
        - eq, ne, gt, gte, lt, lte
        - in, not_in
        - contains, not_contains
        - matches (regex)
        - between
        """
        for op, expected in threshold.items():
            passed, message = ThresholdComparator._apply_operator(actual, op, expected)
            if not passed:
                return False, message
        return True, "All threshold conditions met"

    @staticmethod
    def _apply_operator(
        actual: Any,
        op: str,
        expected: Any,
    ) -> Tuple[bool, str]:
        """Apply a single comparison operator."""
        try:
            if op == "eq":
                result = actual == expected
                return result, f"Expected {expected}, got {actual}"
            elif op == "ne":
                result = actual != expected
                return result, f"Expected not {expected}, got {actual}"
            elif op == "gt":
                result = float(actual) > float(expected)
                return result, f"Expected > {expected}, got {actual}"
            elif op == "gte":
                result = float(actual) >= float(expected)
                return result, f"Expected >= {expected}, got {actual}"
            elif op == "lt":
                result = float(actual) < float(expected)
                return result, f"Expected < {expected}, got {actual}"
            elif op == "lte":
                result = float(actual) <= float(expected)
                return result, f"Expected <= {expected}, got {actual}"
            elif op == "in":
                result = actual in expected
                return result, f"Expected in {expected}, got {actual}"
            elif op == "not_in":
                result = actual not in expected
                return result, f"Expected not in {expected}, got {actual}"
            elif op == "contains":
                result = expected in actual
                return result, f"Expected to contain {expected}, got {actual}"
            elif op == "not_contains":
                result = expected not in actual
                return result, f"Expected not to contain {expected}, got {actual}"
            elif op == "between":
                min_val, max_val = expected
                result = float(min_val) <= float(actual) <= float(max_val)
                return result, f"Expected between {min_val} and {max_val}, got {actual}"
            elif op == "matches":
                import re
                result = bool(re.match(expected, str(actual)))
                return result, f"Expected to match regex {expected}, got {actual}"
            else:
                return False, f"Unknown operator: {op}"
        except (TypeError, ValueError) as e:
            return False, f"Comparison error: {e}"


class HTTPAssertionExecutor:
    """Executes HTTP-based steady state assertions."""

    def __init__(self, timeout: int = 30) -> None:
        self.timeout = timeout
        self.session = requests.Session()

    def execute(
        self,
        assertion: SteadyStateAssertion,
    ) -> AssertionResult:
        """Execute a single HTTP assertion."""
        spec = assertion.spec
        threshold = assertion.threshold or {}

        try:
            method = spec.get("method", "GET").upper()
            url = spec["url"]
            headers = spec.get("headers", {})
            body = spec.get("body")
            json_body = spec.get("json")

            if isinstance(body, str):
                try:
                    json_body = json.loads(body)
                    body = None
                except json.JSONDecodeError:
                    pass

            start_time = time.time()
            response = self.session.request(
                method=method,
                url=url,
                headers=headers,
                data=body,
                json=json_body,
                timeout=self.timeout,
            )
            response_time = (time.time() - start_time) * 1000

            extract = spec.get("extract", {})
            extracted_values = self._extract_values(response, extract)

            if not threshold:
                status_ok = 200 <= response.status_code < 300
                return AssertionResult(
                    name=assertion.name,
                    passed=status_ok,
                    actual_value={"status_code": response.status_code, "response_time_ms": response_time},
                    expected_value={"status_code": "2xx", "response_time_ms": "< " + str(self.timeout * 1000)},
                )

            if "status_code" in threshold:
                actual = response.status_code
                passed, message = ThresholdComparator.compare(actual, {"eq": threshold["status_code"]})
                if not passed:
                    return AssertionResult(
                        name=assertion.name,
                        passed=False,
                        actual_value=actual,
                        expected_value=threshold["status_code"],
                        error=f"Status code mismatch: {message}",
                    )

            if "response_time_ms" in threshold:
                actual = response_time
                passed, message = ThresholdComparator.compare(
                    actual, {"lte": threshold["response_time_ms"]}
                )
                if not passed:
                    return AssertionResult(
                        name=assertion.name,
                        passed=False,
                        actual_value=actual,
                        expected_value=threshold["response_time_ms"],
                        error=f"Response time exceeded: {message}",
                    )

            if "json_path" in threshold:
                json_path_spec = threshold["json_path"]
                for path, path_threshold in json_path_spec.items():
                    jsonpath_expr = jsonpath_parse(path)
                    try:
                        response_json = response.json()
                    except json.JSONDecodeError:
                        return AssertionResult(
                            name=assertion.name,
                            passed=False,
                            actual_value=None,
                            expected_value=None,
                            error="Response is not valid JSON",
                        )

                    matches = jsonpath_expr.find(response_json)
                    if not matches:
                        return AssertionResult(
                            name=assertion.name,
                            passed=False,
                            actual_value=None,
                            expected_value=None,
                            error=f"JSON path {path} not found in response",
                        )

                    actual = matches[0].value
                    passed, message = ThresholdComparator.compare(actual, path_threshold)
                    if not passed:
                        return AssertionResult(
                            name=assertion.name,
                            passed=False,
                            actual_value={path: actual},
                            expected_value={path: path_threshold},
                            error=f"JSON path {path} assertion failed: {message}",
                        )

            return AssertionResult(
                name=assertion.name,
                passed=True,
                actual_value={
                    "status_code": response.status_code,
                    "response_time_ms": response_time,
                    "extracted": extracted_values,
                },
                expected_value=threshold,
            )

        except requests.RequestException as e:
            return AssertionResult(
                name=assertion.name,
                passed=False,
                actual_value=None,
                expected_value=None,
                error=f"HTTP request failed: {str(e)}",
            )
        except Exception as e:
            logger.exception(f"Error executing HTTP assertion {assertion.name}")
            return AssertionResult(
                name=assertion.name,
                passed=False,
                actual_value=None,
                expected_value=None,
                error=f"Unexpected error: {str(e)}",
            )

    @staticmethod
    def _extract_values(response: requests.Response, extract: Dict[str, str]) -> Dict[str, Any]:
        """Extract values from response using JSONPath."""
        result: Dict[str, Any] = {}
        if not extract:
            return result

        try:
            response_json = response.json()
        except json.JSONDecodeError:
            return result

        for name, path in extract.items():
            try:
                jsonpath_expr = jsonpath_parse(path)
                matches = jsonpath_expr.find(response_json)
                if matches:
                    result[name] = matches[0].value
            except Exception as e:
                logger.debug(f"Failed to extract {name} from path {path}: {e}")

        return result

    def close(self) -> None:
        """Close the HTTP session."""
        self.session.close()


class CommandAssertionExecutor:
    """Executes command-based steady state assertions."""

    def execute(
        self,
        assertion: SteadyStateAssertion,
    ) -> AssertionResult:
        """Execute a command-based assertion."""
        import subprocess

        spec = assertion.spec
        threshold = assertion.threshold or {}

        try:
            cmd = spec["command"]
            shell = spec.get("shell", True)
            timeout = spec.get("timeout", 30)

            start_time = time.time()
            if shell:
                result = subprocess.run(
                    cmd,
                    shell=True,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                )
            else:
                result = subprocess.run(
                    cmd if isinstance(cmd, list) else cmd.split(),
                    shell=False,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                )
            execution_time = (time.time() - start_time) * 1000

            actual_exit_code = result.returncode
            actual_stdout = result.stdout.strip()
            actual_stderr = result.stderr.strip()

            if "exit_code" in threshold:
                passed, message = ThresholdComparator.compare(
                    actual_exit_code, {"eq": threshold["exit_code"]}
                )
                if not passed:
                    return AssertionResult(
                        name=assertion.name,
                        passed=False,
                        actual_value=actual_exit_code,
                        expected_value=threshold["exit_code"],
                        error=f"Exit code mismatch: {message}",
                    )

            if "stdout_contains" in threshold:
                expected = threshold["stdout_contains"]
                if expected not in actual_stdout:
                    return AssertionResult(
                        name=assertion.name,
                        passed=False,
                        actual_value=actual_stdout,
                        expected_value=f"contains '{expected}'",
                        error=f"Stdout does not contain expected text",
                    )

            return AssertionResult(
                name=assertion.name,
                passed=True,
                actual_value={
                    "exit_code": actual_exit_code,
                    "stdout": actual_stdout[:500],
                    "stderr": actual_stderr[:500],
                    "execution_time_ms": execution_time,
                },
                expected_value=threshold,
            )

        except subprocess.TimeoutExpired:
            return AssertionResult(
                name=assertion.name,
                passed=False,
                actual_value=None,
                expected_value=None,
                error="Command timed out",
            )
        except Exception as e:
            logger.exception(f"Error executing command assertion {assertion.name}")
            return AssertionResult(
                name=assertion.name,
                passed=False,
                actual_value=None,
                expected_value=None,
                error=f"Unexpected error: {str(e)}",
            )


class SteadyStateValidator:
    """Validates system steady state using assertions."""

    def __init__(self, http_timeout: int = 30) -> None:
        self.http_executor = HTTPAssertionExecutor(timeout=http_timeout)
        self.command_executor = CommandAssertionExecutor()

    def validate(
        self,
        assertions: List[SteadyStateAssertion],
        phase: str = "pre",
    ) -> SteadyStateCheckResult:
        """Run all assertions and return combined result."""
        results: List[AssertionResult] = []
        all_passed = True

        logger.info(f"Running {len(assertions)} steady state assertions ({phase} phase)")

        for assertion in assertions:
            logger.debug(f"Executing assertion: {assertion.name} (type={assertion.type})")

            if assertion.type == "http":
                result = self.http_executor.execute(assertion)
            elif assertion.type == "command":
                result = self.command_executor.execute(assertion)
            else:
                result = AssertionResult(
                    name=assertion.name,
                    passed=False,
                    actual_value=None,
                    expected_value=None,
                    error=f"Unknown assertion type: {assertion.type}",
                )

            if not result.passed:
                all_passed = False
                logger.warning(
                    f"Assertion failed: {assertion.name} - {result.error}"
                )
            else:
                logger.debug(f"Assertion passed: {assertion.name}")

            results.append(result)

        check_result = SteadyStateCheckResult(
            phase=phase,
            assertions=results,
            all_passed=all_passed,
            timestamp=datetime.now(),
        )

        if all_passed:
            logger.info(f"All {len(assertions)} assertions passed ({phase} phase)")
        else:
            failed_count = sum(1 for r in results if not r.passed)
            logger.warning(f"{failed_count}/{len(assertions)} assertions failed ({phase} phase)")

        return check_result

    def close(self) -> None:
        """Close all executors."""
        self.http_executor.close()
