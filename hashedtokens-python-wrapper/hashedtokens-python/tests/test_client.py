import json
import unittest
from unittest.mock import patch

from hashedtokens import EDMSProtocolError, TransactionTimeout, request
from hashedtokens.sync_http import HTTPResponse


def response(status_code, value):
    return HTTPResponse(
        status_code=status_code,
        reason="OK" if status_code < 400 else "Bad Request",
        headers={"Content-Type": "application/json"},
        body=json.dumps(value).encode("utf-8"),
    )


def final_result(*, code=0, target_status=200):
    return {
        "status": {
            "code": code,
            "name": {0: "OK", 104: "DUPLICATE_QP"}.get(code, "UNKNOWN"),
            "message": "test result",
        },
        "target_status": target_status,
        "endpoint_id": "E0001-AAA",
        "request_number": 1,
        "response": {
            "status": target_status,
            "headers": {"content-type": "application/json"},
            "body": {"ok": True},
            "time_ms": 12,
        },
    }


class BlockingClientTests(unittest.TestCase):
    @patch("hashedtokens.client.time.sleep")
    @patch("hashedtokens.client.request_json")
    def test_posts_test_and_insert_then_blocks_polling_until_done(
        self, request_mock, sleep_mock
    ):
        request_mock.side_effect = [
            response(202, {"ok": True, "transaction_id": "job-123", "ops": "test_and_insert"}),
            response(200, {"status": "running"}),
            response(200, {"status": "done", "result": final_result()}),
        ]

        result = request(
            "https://httpbin.org/get?existing=yes",
            {"page": 2, "tag": ["a", "b"]},
            "GET",
            edms_url="http://localhost:3000",
            collection="wrapper-test",
            headers={"Accept": "application/json"},
        )

        submission_call = request_mock.call_args_list[0]
        self.assertEqual(submission_call.args[0], "http://localhost:3000/hashedtokens/edms/api/collections/")
        self.assertEqual(submission_call.args[1], "POST")
        payload = submission_call.args[2]
        self.assertEqual(payload["ops"], "test_and_insert")
        self.assertEqual(payload["endpoint_str"], "https://httpbin.org/get?existing=yes&page=2&tag=a&tag=b")
        self.assertEqual(payload["method"], "GET")
        self.assertEqual(payload["request_body"], {})
        self.assertEqual(payload["headers"], {"Accept": "application/json"})
        self.assertTrue(payload["return_response"])
        self.assertEqual(request_mock.call_args_list[1].args[0], "http://localhost:3000/jobs/job-123")
        self.assertEqual(request_mock.call_args_list[2].args[0], "http://localhost:3000/jobs/job-123")
        sleep_mock.assert_called_once_with(0.5)
        self.assertEqual(result.response_obj.status_code, 200)
        self.assertEqual(result.response_obj.json(), {"ok": True})
        self.assertEqual(result.ht_response["status"]["code"], 0)

    @patch("hashedtokens.client.time.sleep")
    @patch("hashedtokens.client.request_json")
    def test_post_method_sends_request_body_to_edms(self, request_mock, _sleep_mock):
        request_mock.side_effect = [
            response(202, {"ok": True, "transaction_id": "job-post"}),
            response(200, {"status": "done", "result": final_result()}),
        ]

        request(
            "https://example.test/items",
            {"title": "hello"},
            "POST",
            edms_url="http://localhost:3000",
        )

        payload = request_mock.call_args_list[0].args[2]
        self.assertEqual(payload["ops"], "test_and_insert")
        self.assertEqual(payload["request_body"], {"title": "hello"})

    @patch("hashedtokens.client.time.sleep")
    @patch("hashedtokens.client.request_json")
    def test_target_404_is_returned_as_a_completed_test(self, request_mock, _sleep_mock):
        result_body = final_result(target_status=404)
        request_mock.side_effect = [
            response(202, {"ok": True, "transaction_id": "job-404"}),
            response(200, {"status": "done", "result": result_body}),
        ]

        result = request("https://example.test/missing", method="GET")

        self.assertEqual(result.response_obj.status_code, 404)
        self.assertEqual(result.ht_response["status"]["code"], 0)

    @patch("hashedtokens.client.time.sleep")
    @patch("hashedtokens.client.request_json")
    def test_duplicate_qp_result_is_returned(self, request_mock, _sleep_mock):
        request_mock.side_effect = [
            response(202, {"ok": True, "transaction_id": "job-dup"}),
            response(200, {"status": "done", "result": final_result(code=104)}),
        ]

        result = request("https://example.test/items", method="GET")

        self.assertEqual(result.ht_response["status"]["code"], 104)
        self.assertEqual(result.response_obj.status_code, 200)

    @patch("hashedtokens.client.request_json")
    def test_immediate_edms_validation_error_is_returned(self, request_mock):
        error = {
            "ok": False,
            "status": {"code": 103, "name": "INVALID_PARAM", "message": "invalid"},
            "detail": "invalid parameter",
        }
        request_mock.return_value = response(400, error)

        result = request("https://example.test/items", method="GET")

        self.assertIsNone(result.response_obj)
        self.assertEqual(result.ht_response["status"]["code"], 103)
        request_mock.assert_called_once()

    @patch("hashedtokens.client.time.sleep")
    @patch("hashedtokens.client.request_json")
    def test_overall_timeout_raises_while_polling(self, request_mock, _sleep_mock):
        def accepted_or_running(url, method, *_args, **_kwargs):
            if method == "POST":
                return response(202, {"ok": True, "transaction_id": "job-slow"})
            return response(200, {"status": "running"})

        request_mock.side_effect = accepted_or_running

        with self.assertRaises(TransactionTimeout) as raised:
            request("https://example.test/slow", method="GET", timeout=0.01)

        self.assertEqual(raised.exception.transaction_id, "job-slow")

    @patch("hashedtokens.client.request_json")
    def test_invalid_method_fails_before_network(self, request_mock):
        with self.assertRaises(ValueError):
            request("https://example.test/items", method="TRACE")
        request_mock.assert_not_called()

    @patch("hashedtokens.client.request_json")
    def test_sensitive_headers_require_explicit_permission(self, request_mock):
        with self.assertRaisesRegex(ValueError, "EDMS may store"):
            request(
                "https://example.test/items",
                method="GET",
                headers={"Authorization": "Bearer secret"},
            )
        request_mock.assert_not_called()

    @patch("hashedtokens.client.request_json")
    def test_unexpected_final_status_is_rejected(self, request_mock):
        request_mock.side_effect = [
            response(202, {"ok": True, "transaction_id": "job-bad"}),
            response(200, {"status": "done", "result": {"status": {"code": 999}}}),
        ]

        with self.assertRaises(EDMSProtocolError):
            request("https://example.test/items", method="GET")


if __name__ == "__main__":
    unittest.main()
