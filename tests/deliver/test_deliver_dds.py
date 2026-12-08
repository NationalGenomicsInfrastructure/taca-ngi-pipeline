import unittest
from unittest.mock import MagicMock, patch

from taca_ngi_pipeline.deliver.deliver_dds import (
    DelivererInterruptedError,
    deliver_to_dds,
)


class TestDeliverDDS(unittest.TestCase):
    def test_successful_delivery(self):
        # Mocking the deliver_to_dds function
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.some_dependency"
        ) as mock_dependency:
            mock_dependency.return_value = True
            result = deliver_to_dds("project_id", "destination_path")
            self.assertTrue(result)

    def test_delivery_failure(self):
        # Mocking the deliver_to_dds function to simulate failure
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.some_dependency"
        ) as mock_dependency:
            mock_dependency.side_effect = Exception("Delivery failed")
            with self.assertRaises(Exception):
                deliver_to_dds("project_id", "destination_path")

    def test_edge_case_empty_project_id(self):
        # Testing edge case with empty project_id
        with self.assertRaises(ValueError):
            deliver_to_dds("", "destination_path")

    def test_edge_case_empty_destination_path(self):
        # Testing edge case with empty destination_path
        with self.assertRaises(ValueError):
            deliver_to_dds("project_id", "")


class TestDeliverProject(unittest.TestCase):
    def setUp(self):
        self.mock_deliverer = MagicMock()
        self.mock_deliverer.projectid = "test_project"
        self.mock_deliverer.stagingpath = "/mock/staging/path"
        self.mock_deliverer.sensitive = True
        self.mock_deliverer.force = False

    def test_already_delivered(self):
        self.mock_deliverer.get_delivery_status.return_value = "DELIVERED"
        result = self.mock_deliverer.deliver_project()
        self.assertTrue(result)
        self.mock_deliverer.logger.info.assert_called_with(
            "test_project has already been delivered. This project will not be delivered again this time."
        )

    def test_in_progress_delivery(self):
        self.mock_deliverer.get_delivery_status.return_value = "IN_PROGRESS"
        with self.assertRaises(DelivererInterruptedError):
            self.mock_deliverer.deliver_project()
        self.mock_deliverer.logger.error.assert_called_with(
            "Project test_project is already under delivery. Multiple deliveries are not allowed"
        )

    def test_partial_delivery_user_proceeds(self):
        self.mock_deliverer.get_delivery_status.return_value = "PARTIAL"
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=True
        ):
            result = self.mock_deliverer.deliver_project()
            self.assertTrue(result)
            self.mock_deliverer.logger.info.assert_called_with(
                "test_project has already been partially delivered. User confirmed to proceed."
            )

    def test_partial_delivery_user_aborts(self):
        self.mock_deliverer.get_delivery_status.return_value = "PARTIAL"
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=False
        ):
            result = self.mock_deliverer.deliver_project()
            self.assertFalse(result)
            self.mock_deliverer.logger.error.assert_called_with(
                "test_project has already been partially delivered. User decided to not proceed."
            )

    def test_sensitive_flag_correct(self):
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=True
        ):
            result = self.mock_deliverer.deliver_project()
            self.assertTrue(result)
            self.mock_deliverer.logger.info.assert_called_with(
                "Delivering test_project with DDS. Project marked as SENSITIVE=True"
            )

    def test_sensitive_flag_wrong(self):
        self.mock_deliverer.sensitive = False
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=False
        ):
            result = self.mock_deliverer.deliver_project()
            self.assertFalse(result)
            self.mock_deliverer.logger.error.assert_called_with(
                "test_project delivery has been aborted. Sensitive level was WRONG."
            )

    def test_no_staged_samples(self):
        self.mock_deliverer.get_samples_from_charon.side_effect = AssertionError(
            "No staged samples found in Charon"
        )
        with self.assertRaises(AssertionError):
            self.mock_deliverer.deliver_project()
        self.mock_deliverer.logger.warning.assert_called_with(
            "No staged samples found in Charon"
        )

    def test_successful_delivery(self):
        self.mock_deliverer.get_delivery_status.return_value = "STAGED"
        self.mock_deliverer.get_samples_from_charon.return_value = [
            "sample1",
            "sample2",
        ]
        self.mock_deliverer.upload_data.return_value = "uploaded"
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=True
        ):
            result = self.mock_deliverer.deliver_project()
            self.assertTrue(result)
            self.mock_deliverer.logger.info.assert_called_with(
                "Delivery status for project test_project, delivery project  is uploaded"
            )


class TestDeliverRunFolder(unittest.TestCase):
    def setUp(self):
        self.mock_deliverer = MagicMock()
        self.mock_deliverer.projectid = "test_project"
        self.mock_deliverer.stagingpath = "/mock/staging/path"
        self.mock_deliverer.datapath = "/mock/data/path"
        self.mock_deliverer.fcid = "mock_fcid"
        self.mock_deliverer.sensitive = True

    def test_sensitive_flag_correct(self):
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=True
        ):
            result = self.mock_deliverer.deliver_run_folder()
            self.assertTrue(result)
            self.mock_deliverer.logger.info.assert_called_with(
                "Delivering test_project with DDS. Project marked as SENSITIVE=True"
            )

    def test_sensitive_flag_wrong(self):
        self.mock_deliverer.sensitive = False
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=False
        ):
            result = self.mock_deliverer.deliver_run_folder()
            self.assertFalse(result)
            self.mock_deliverer.logger.error.assert_called_with(
                "test_project delivery has been aborted. Sensitive level was WRONG."
            )

    def test_symlinking_files_success(self):
        with (
            patch(
                "taca_ngi_pipeline.deliver.deliver_dds.create_folder"
            ) as mock_create_folder,
            patch("os.symlink") as mock_symlink,
        ):
            result = self.mock_deliverer.deliver_run_folder()
            self.assertTrue(result)
            mock_create_folder.assert_called_once_with("/mock/staging/path")
            mock_symlink.assert_any_call(
                "/mock/data/path/mock_fcid.tar", "/mock/staging/path/mock_fcid.tar"
            )
            mock_symlink.assert_any_call(
                "/mock/data/path/mock_fcid.tar.md5",
                "/mock/staging/path/mock_fcid.tar.md5",
            )
            self.mock_deliverer.logger.info.assert_called_with(
                "Symlinking files /mock/data/path/mock_fcid.tar and /mock/data/path/mock_fcid.tar.md5 to /mock/staging/path"
            )

    def test_symlinking_files_failure(self):
        with (
            patch("taca_ngi_pipeline.deliver.deliver_dds.create_folder"),
            patch("os.symlink", side_effect=OSError("Symlink error")),
        ):
            result = self.mock_deliverer.deliver_run_folder()
            self.assertFalse(result)
            self.mock_deliverer.logger.error.assert_called_with(
                "Unable to symlink files to /mock/staging/path. Please check that the files exist and that the filenames match the flowcell ID. Error: \n Symlink error"
            )

    def test_successful_dds_upload(self):
        self.mock_deliverer.upload_data.return_value = True
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=True
        ):
            result = self.mock_deliverer.deliver_run_folder()
            self.assertTrue(result)
            self.mock_deliverer.logger.info.assert_called_with(
                "DDS upload for project test_project to delivery project  was sucessful"
            )

    def test_failed_dds_upload(self):
        self.mock_deliverer.upload_data.return_value = False
        with patch(
            "taca_ngi_pipeline.deliver.deliver_dds.proceed_or_not", return_value=True
        ):
            result = self.mock_deliverer.deliver_run_folder()
            self.assertFalse(result)
            self.mock_deliverer.logger.error.assert_called_with(
                "Something when wrong when uploading test_project to DDS project "
            )


if __name__ == "__main__":
    unittest.main()
