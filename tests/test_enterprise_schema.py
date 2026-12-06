"""Exercise the production startup gate with real catalog migrations."""

import tempfile
import unittest
from pathlib import Path

from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from sqlalchemy import text

from ranklens_enterprise.api import create_app
from ranklens_enterprise.database import assert_schema_ready, build_engine
from ranklens_enterprise.settings import Settings


class EnterpriseSchemaTests(unittest.TestCase):
    def test_api_startup_requires_current_revision_and_required_columns(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            url = f"sqlite:///{root / 'catalog.sqlite3'}"
            engine = build_engine(url)
            self.addCleanup(engine.dispose)
            config = Config()
            config.set_main_option(
                "script_location",
                str(Path(__file__).resolve().parents[1] / "python/ranklens_enterprise/migrations"),
            )

            def upgrade(revision: str) -> None:
                with engine.begin() as connection:
                    config.attributes["connection"] = connection
                    command.upgrade(config, revision)

            app = create_app(Settings(url, root / "objects", ()))
            upgrade("0027_evidence_export_grants")
            with self.assertRaisesRegex(RuntimeError, "found 0027_evidence_export_grants"):
                with TestClient(app):
                    self.fail("API accepted an old schema")

            upgrade("head")
            with TestClient(app) as client:
                self.assertEqual(client.get("/healthz").status_code, 200)

            with engine.begin() as connection:
                connection.execute(text(
                    "ALTER TABLE evidence_export_grants DROP COLUMN cancelled_at"
                ))
            with self.assertRaisesRegex(RuntimeError, r"evidence_export_grants\.cancelled_at"):
                assert_schema_ready(engine)

    def test_empty_unknown_and_extra_revision_markers_fail_closed(self) -> None:
        engine = build_engine("sqlite:///:memory:")
        self.addCleanup(engine.dispose)
        config = Config()
        config.set_main_option(
            "script_location",
            str(Path(__file__).resolve().parents[1] / "python/ranklens_enterprise/migrations"),
        )
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
            connection.execute(text(
                "INSERT INTO alembic_version (version_num) VALUES ('unrecognized')"
            ))
        with self.assertRaisesRegex(RuntimeError, "unrecognized"):
            assert_schema_ready(engine)
        with engine.begin() as connection:
            connection.execute(text("DELETE FROM alembic_version"))
        with self.assertRaisesRegex(RuntimeError, "found none"):
            assert_schema_ready(engine)
