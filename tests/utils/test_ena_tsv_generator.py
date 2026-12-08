import os
import shutil
import tempfile
import unittest
from unittest.mock import Mock, patch

from ibm_cloud_sdk_core import ApiException

from taca_ngi_pipeline.utils.ena_tsv_generator import tsv_generator

# Contents of the gs_configs/metadata_instrument_mappings document
INSTRUMENT_MAP = {
    "Illumina NovaSeq 6000": "Illumina NovaSeq 6000",
    "Illumina MiSeq": "Illumina MiSeq",
    "Illumina NovaSeqXPlus": "Illumina NovaSeq X Plus",
}


def mock_instrument_map(mock_proj_conn, doc=None, error=None):
    """Make the mocked StatusDB connection return the instrument mapping doc.

    Pass ``error`` to make the lookup raise instead.
    """
    get_document = mock_proj_conn.return_value.connection.get_document
    if error is not None:
        get_document.side_effect = error
    else:
        if doc is None:
            doc = {"instruments": INSTRUMENT_MAP}
        get_document.return_value.get_result.return_value = doc
    return get_document


class TestTsvGenerator(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.log = Mock()
        cls.pid = "P12345"

        # Mock ProjectSummaryConnection
        cls.pcon = Mock()
        couch_doc = {
            "project_id": cls.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5": "abc123"},
                    "P12345_1001_R2_001.fastq.gz": {"md5": "def456"},
                }
            },
            "details": {
                "portal_id": "ORDER123",
                "insert_size_aimed_for": "350",
                "library_selection": "PCR",
                "library_source": "GENOMIC",
                "library_strategy": "WGS",
                "sequencing_platform": "Illumina NovaSeq 6000",
                "library_construction_method": "TruSeq DNA",
                "sequencing_setup": "150-8-8-150",
            },
            "samples": {
                "P12345_1001": {"library_prep": {"A": {"sequenced_fc": "ABC123"}}}
            },
            "open_date": "2024-01-01",
        }
        cls.pcon.get_entry.return_value = couch_doc

        # Mock GenericFlowcellRunConnection
        cls.fcon = Mock()
        cls.fcon.get_project_flowcell.return_value = {
            "flowcell_1": {
                "run_name": "run_1",
                "RunInfo": {"Id": "run_id_1"},
            }
        }

        cls.outdir = tempfile.mkdtemp()
        cls.db_conf = None

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.outdir)

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_tsv_generator_init(self, mock_fc_conn, mock_proj_conn):
        """Test tsv_generator initialization"""
        mock_proj_conn.return_value.get_entry.return_value = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5": "abc123"},
                }
            },
            "details": {
                "sequencing_setup": "150-8-8-150",
                "sequencing_platform": "Illumina NovaSeqXPlus",
            },
            "samples": {"P12345_1001": {}},
        }
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=self.log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
            validation_errors_to_stdout=False,
        )
        self.assertEqual(gen.project_doc["project_id"], self.pid)
        self.assertIsNotNone(gen.common_details)

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_check_and_load_outdir(self, mock_fc_conn, mock_proj_conn):
        """Test outdir validation and creation"""
        mock_proj_conn.return_value.get_entry.return_value = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5": "abc123"},
                }
            },
            "details": {"sequencing_setup": "150-8-8-150"},
            "samples": {"P12345_1001": {}},
        }
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        test_outdir = tempfile.mkdtemp()
        try:
            gen = tsv_generator(
                self.pid,
                outdir=test_outdir,
                LOG=self.log,
                db_conf=self.db_conf,
                log_file_path=test_outdir,
                validation_errors_to_stdout=False,
            )
            self.assertEqual(gen.outdir, test_outdir)
            self.assertTrue(os.path.isdir(gen.outdir))
        finally:
            shutil.rmtree(test_outdir)

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_set_common_details(self, mock_fc_conn, mock_proj_conn):
        """Test that common details are set correctly"""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {"P12345_1001_R1_001.fastq.gz": {"md5": "abc"}},
            },
            "details": {
                "portal_id": "ORDER123",
                "sequencing_platform": "Illumina MiSeq",
                "library_strategy": "WGS",
                "sequencing_setup": "150-8-8-150",
            },
            "samples": {"P12345_1001": {}},
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=self.log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
            validation_errors_to_stdout=False,
        )
        self.assertEqual(gen.common_details["unit_internal_project_id"], self.pid)
        self.assertEqual(gen.common_details["library_layout"], "PAIRED")
        self.assertEqual(gen.common_details["order_id"], "ORDER123")
        self.assertEqual(gen.common_details["instrument_model"], "Illumina MiSeq")

    def _build_inst_map_generator(self, mock_fc_conn, mock_proj_conn, platform):
        mock_proj_conn.return_value.get_entry.return_value = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {"P12345_1001_R1_001.fastq.gz": {"md5": "abc"}},
            },
            "details": {
                "sequencing_setup": "150-8-8-150",
                "sequencing_platform": platform,
            },
            "samples": {"P12345_1001": {}},
        }
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        log = Mock()
        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
        )
        return gen, log

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_instrument_model_mapped(self, mock_fc_conn, mock_proj_conn):
        """LIMS sequencing platform is translated using the StatusDB mapping"""
        get_document = mock_instrument_map(mock_proj_conn)

        gen, log = self._build_inst_map_generator(
            mock_fc_conn, mock_proj_conn, "Illumina NovaSeqXPlus"
        )

        get_document.assert_called_once_with(
            db="gs_configs", doc_id="metadata_instrument_mappings"
        )
        self.assertEqual(gen.instrument_map, INSTRUMENT_MAP)
        self.assertEqual(
            gen.common_details["instrument_model"], "Illumina NovaSeq X Plus"
        )
        log.error.assert_not_called()

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_instrument_model_unmapped_platform(self, mock_fc_conn, mock_proj_conn):
        """A platform missing from the mapping gives an empty instrument model"""
        mock_instrument_map(mock_proj_conn)

        gen, _ = self._build_inst_map_generator(
            mock_fc_conn, mock_proj_conn, "Some Unknown Sequencer"
        )

        self.assertEqual(gen.common_details["instrument_model"], "")

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_instrument_map_document_missing(self, mock_fc_conn, mock_proj_conn):
        """A failed lookup (e.g. 404) is logged and falls back to an empty map"""
        mock_instrument_map(
            mock_proj_conn, error=ApiException(404, message="not_found")
        )

        gen, log = self._build_inst_map_generator(
            mock_fc_conn, mock_proj_conn, "Illumina MiSeq"
        )

        self.assertEqual(gen.instrument_map, {})
        self.assertEqual(gen.common_details["instrument_model"], "")
        log.error.assert_called_once()
        self.assertIn("not_found", log.error.call_args.args[0])

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_instrument_map_without_instruments_key(self, mock_fc_conn, mock_proj_conn):
        """A mapping doc without an 'instruments' key falls back to an empty map"""
        mock_instrument_map(mock_proj_conn, doc={"_id": "metadata_instrument_mappings"})

        gen, log = self._build_inst_map_generator(
            mock_fc_conn, mock_proj_conn, "Illumina MiSeq"
        )

        self.assertEqual(gen.instrument_map, {})
        log.error.assert_called_once_with(
            "Instrument mapping not found in the configuration."
        )

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_load_staged_files(self, mock_fc_conn, mock_proj_conn):
        """Test that staged files are loaded correctly"""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5": "abc123"},
                    "P12345_1001_R2_001.fastq.gz": {"md5": "def456"},
                }
            },
            "details": {"sequencing_setup": "150-8-8-150"},
            "samples": {"P12345_1001": {}},
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=self.log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
            validation_errors_to_stdout=False,
        )
        self.assertIn("P12345_1001_001", gen.file_pairs_delivered)

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.validate_genomics_data")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_validation_error_log_file_created(
        self, mock_fc_conn, mock_proj_conn, mock_validate
    ):
        """Test that a dedicated validation error log file is created."""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5_sum": "abc123"},
                }
            },
            "details": {
                "sequencing_setup": "150-8-8-150",
                "sequencing_platform": "Illumina MiSeq",
            },
            "samples": {"P12345_1001": {}},
            "open_date": "2024-01-01",
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)
        mock_validate.return_value = [
            {
                "row": 2,
                "field": "library_strategy",
                "message": "Missing required field: library_strategy",
            }
        ]

        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=self.log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
            validation_errors_to_stdout=False,
        )
        gen.generate_and_validate_tsv_file()

        self.assertTrue(os.path.exists(gen.error_log_file))
        with open(gen.error_log_file, "r") as error_log_handle:
            error_log_contents = error_log_handle.read()
        self.assertIn(
            "Row 2, field library_strategy: Missing required field: library_strategy",
            error_log_contents,
        )

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_generate_and_validate_tsv_file(self, mock_fc_conn, mock_proj_conn):
        """Test TSV file generation and validation"""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5_sum": "abc123"},
                    "P12345_1001_R2_001.fastq.gz": {"md5_sum": "def456"},
                }
            },
            "details": {
                "portal_id": "ORDER123",
                "insert_size_aimed_for": "350",
                "library_selection": "PCR",
                "library_source": "GENOMIC",
                "library_strategy": "WGS",
                "sequencing_platform": "Illumina NovaSeq 6000",
                "library_construction_method": "TruSeq DNA",
                "sequencing_setup": "150-8-8-150",
            },
            "samples": {"P12345_1001": {"customer_name": "Sample_001"}},
            "open_date": "2024-01-01",
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=self.log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
            validation_errors_to_stdout=False,
        )
        tsv_file_path = gen.generate_and_validate_tsv_file()

        # Verify TSV file was created
        self.assertTrue(os.path.exists(tsv_file_path))
        self.assertEqual(
            tsv_file_path, os.path.join(self.outdir, f"{self.pid}_submission.tsv")
        )

        # Verify TSV file content
        with open(tsv_file_path, "r") as f:
            lines = f.readlines()

        # Should have header + at least one data row
        self.assertGreaterEqual(len(lines), 2)

        # Verify header contains expected columns
        header = lines[0].strip().split("\t")
        self.assertIn("study_alias", header)
        self.assertIn("sample_alias", header)
        self.assertIn("instrument_model", header)
        self.assertIn("library_layout", header)
        self.assertIn("file_name", header)
        self.assertIn("file_md5", header)

        # Verify data row contains expected values
        data_row = lines[1].strip().split("\t")
        self.assertEqual(len(data_row), len(header))

        # Check specific field values
        study_idx = header.index("study_alias")
        instrument_idx = header.index("instrument_model")
        layout_idx = header.index("library_layout")

        self.assertEqual(data_row[instrument_idx], "Illumina NovaSeq 6000")
        self.assertEqual(data_row[layout_idx], "PAIRED")

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.validate_genomics_data")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_validate_tsv_file(self, mock_fc_conn, mock_proj_conn, mock_validate):
        """Test TSV file validation against schema"""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5_sum": "abc123"},
                    "P12345_1001_R2_001.fastq.gz": {"md5_sum": "def456"},
                }
            },
            "details": {
                "sequencing_setup": "150-8-8-150",
                "sequencing_platform": "Illumina MiSeq",
            },
            "samples": {"P12345_1001": {}},
            "open_date": "2024-01-01",
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)
        mock_validate.return_value = []  # No validation errors

        log = Mock()
        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
        )
        gen.generate_and_validate_tsv_file()

        # R1/R2 pair should produce a single row, which is what gets validated
        self.assertEqual(len(gen.tsv_data), 1)
        mock_validate.assert_called_once_with(tsv_data=gen.tsv_data)
        log.error.assert_not_called()

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.validate_genomics_data")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_validate_tsv_file_with_errors(
        self, mock_fc_conn, mock_proj_conn, mock_validate
    ):
        """Test TSV file validation with schema errors"""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5_sum": "abc123"},
                }
            },
            "details": {
                "sequencing_setup": "150-8-8-150",
            },
            "samples": {"P12345_1001": {}},
            "open_date": "2024-01-01",
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        # Mock validation errors
        validation_errors = [
            {
                "row": 2,
                "field": "library_strategy",
                "message": "Missing required field: library_strategy",
            }
        ]
        mock_validate.return_value = validation_errors
        row_message = (
            "Row 2, field library_strategy: Missing required field: library_strategy"
        )

        for to_stdout in (False, True):
            with self.subTest(validation_errors_to_stdout=to_stdout):
                mock_validate.reset_mock()
                log = Mock()
                gen = tsv_generator(
                    self.pid,
                    outdir=self.outdir,
                    LOG=log,
                    db_conf=self.db_conf,
                    log_file_path=self.outdir,
                    validation_errors_to_stdout=to_stdout,
                )
                gen.generate_and_validate_tsv_file()

                mock_validate.assert_called_once_with(tsv_data=gen.tsv_data)
                log.error.assert_called()
                logged = [c.args[0] for c in log.error.call_args_list]
                # Detailed row errors only go to the logger when requested
                self.assertEqual(row_message in logged, to_stdout)

    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.validate_genomics_data")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.ProjectSummaryConnection")
    @patch("taca_ngi_pipeline.utils.ena_tsv_generator.GenericFlowcellRunConnection")
    def test_sample_in_staged_files_not_in_samples(
        self, mock_fc_conn, mock_proj_conn, mock_validate
    ):
        """Test that samples present in staged_files but not in samples are added with empty details"""
        project_doc = {
            "project_id": self.pid,
            "staged_files": {
                "P12345_1001": {
                    "P12345_1001_R1_001.fastq.gz": {"md5_sum": "abc123"},
                },
                "P12345_1002": {
                    "P12345_1002_R1_001.fastq.gz": {"md5_sum": "abc123"},
                },
            },
            "details": {
                "sequencing_setup": "150-8-8-150",
            },
            "samples": {"P12345_1001": {}},
            "open_date": "2024-01-01",
        }
        mock_proj_conn.return_value.get_entry.return_value = project_doc
        mock_fc_conn.return_value.get_project_flowcell.return_value = {}
        mock_instrument_map(mock_proj_conn)

        # Mock validation errors
        validation_errors = [
            {"row": 2, "message": "Missing required field: library_strategy"}
        ]
        mock_validate.return_value = validation_errors

        gen = tsv_generator(
            self.pid,
            outdir=self.outdir,
            LOG=self.log,
            db_conf=self.db_conf,
            log_file_path=self.outdir,
            validation_errors_to_stdout=False,
        )
        self.assertIn("P12345_1002", gen.samples)
        self.assertIn("P12345_1002_001", gen.file_pairs_delivered)


if __name__ == "__main__":
    unittest.main()
