import unittest
from unittest.mock import patch, MagicMock
from lambda_function import lambda_handler

class TestLambdaFunction(unittest.TestCase):

    @patch("lambda_function.boto3.client")
    @patch("lambda_function.datetime")
    def test_lambda_handler(self, mock_datetime, mock_boto_client):
        # --- Mock datetime ---
        mock_dt_instance = MagicMock()
        mock_dt_instance.isoformat.return_value = "2025-01-01T12:00:00Z"
        mock_datetime.utcnow.return_value = mock_dt_instance

        # --- Mock S3 ---
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: b"hello")
        }

        mock_boto_client.return_value = mock_s3

        # --- Fake event ---
        event = {"bucket": "my-bucket", "key": "my-file.txt"}

        # --- Call the handler ---
        result = lambda_handler(event, None)

        # --- Assertions ---
        self.assertEqual(result["length"], 5)
        self.assertEqual(result["uppercase"], "HELLO")
        self.assertEqual(result["timestamp"], "2025-01-01T12:00:00Z")

        # --- Ensure S3 was called correctly ---
        mock_s3.get_object.assert_called_once_with(
            Bucket="my-bucket",
            Key="my-file.txt"
        )

    def test_lambda_handler_invalid_event(self):
        event = {"invalid": "data"} #Missing 'body'

        expected_status = "error"

        result = lambda_handler(event, None)

        self.assertEqual(result.get("status"), expected_status)

if __name__ == "__main__":
    unittest.main()