import os

import pytest

from git_config import GitConnector
from persistence import PersistenceManager
from relay_client import RelayClient
from s3rn import S3RemoteDocument, S3RemoteFolder
from sync_engine import SyncEngine

RELAY_ID = "85a06712-af14-47bc-a859-e8106cc786e8"
FOLDER_ID = "3667fcda-755e-472b-abea-4b4fc96873a9"
EXCLUDED_DOC_ID = "615bae6b-9ca2-4d73-8b63-1d8145276125"
KEPT_DOC_ID = "715bae6b-9ca2-4d73-8b63-1d8145276125"


class FakeRelayClient(RelayClient):
    def __init__(self):
        self.fetched = []

    def fetch_document_content(self, resource):
        self.fetched.append(resource.document_id)
        return "text"


@pytest.fixture
def engine(tmp_path):
    (tmp_path / "git_connectors.toml").write_text(f"""
[[git_connector]]
relay_id = "{RELAY_ID}"
shared_folder_id = "{FOLDER_ID}"
prefix = "team"
exclude = ["scratch/queue/"]
""")
    persistence = PersistenceManager(str(tmp_path))
    persistence.load_persistent_data(RELAY_ID)
    return SyncEngine(str(tmp_path), FakeRelayClient(), persistence)


def mirrored(engine, path):
    base = engine.persistence_manager.get_folder_path_with_prefix(RELAY_ID, FOLDER_ID)
    return os.path.join(base, path)


def sync(engine, old, new, incremental=False):
    return engine._apply_remote_folder_changes(
        RELAY_ID, S3RemoteFolder(RELAY_ID, FOLDER_ID), old, new, incremental=incremental
    )


FILEMETA = {
    "/scratch/queue": {"id": "815bae6b-9ca2-4d73-8b63-1d8145276125", "type": "folder"},
    "/scratch/queue/message.md": {"id": EXCLUDED_DOC_ID, "type": "markdown"},
    "/scratch/queue-notes.md": {"id": KEPT_DOC_ID, "type": "markdown"},
}


@pytest.mark.parametrize("incremental", [False, True])
def test_excluded_paths_are_neither_fetched_nor_written(engine, incremental):
    sync(engine, {}, FILEMETA, incremental)

    assert engine.relay_client.fetched == [KEPT_DOC_ID]
    assert os.path.exists(mirrored(engine, "scratch/queue-notes.md"))
    assert not os.path.exists(mirrored(engine, "scratch/queue"))


def test_a_file_mirrored_before_its_exclusion_is_deleted(engine):
    os.makedirs(mirrored(engine, "scratch/queue"))
    with open(mirrored(engine, "scratch/queue/message.md"), "w") as f:
        f.write("text")

    sync(engine, FILEMETA, FILEMETA)

    assert not os.path.exists(mirrored(engine, "scratch/queue/message.md"))


def test_a_content_update_to_an_excluded_document_is_not_written(engine):
    persistence = engine.persistence_manager
    persistence.filemeta_folders[RELAY_ID][FOLDER_ID] = FILEMETA
    persistence._build_resource_index(RELAY_ID)

    operation = engine.handle_document_update(
        S3RemoteDocument(RELAY_ID, FOLDER_ID, EXCLUDED_DOC_ID), "text", "hash"
    )

    assert operation is None
    assert not os.path.exists(mirrored(engine, "scratch/queue/message.md"))


@pytest.mark.parametrize("exclude", ["scratch/queue", [""], ["/"], [1]])
def test_a_malformed_exclude_is_refused(exclude):
    with pytest.raises(ValueError):
        GitConnector(shared_folder_id=FOLDER_ID, relay_id=RELAY_ID, exclude=exclude)


def test_a_document_moved_into_an_excluded_path_and_out_again(engine):
    persistence = engine.persistence_manager

    def move(path):
        filemeta = {path: {"id": KEPT_DOC_ID, "type": "markdown"}}
        sync(engine, persistence.filemeta_folders[RELAY_ID].get(FOLDER_ID, {}), filemeta, True)
        persistence.filemeta_folders[RELAY_ID][FOLDER_ID] = filemeta
        persistence._build_resource_index(RELAY_ID)

    def edit():
        engine.handle_document_update(
            S3RemoteDocument(RELAY_ID, FOLDER_ID, KEPT_DOC_ID), "edited", "hash"
        )

    move("/public.md")
    move("/scratch/queue/message.md")
    edit()

    assert not os.path.exists(mirrored(engine, "public.md"))
    assert not os.path.exists(mirrored(engine, "scratch/queue/message.md"))

    move("/public.md")

    assert os.path.exists(mirrored(engine, "public.md"))


def test_stale_local_state_does_not_outrank_an_excluded_path(engine):
    persistence = engine.persistence_manager
    persistence.local_file_state[RELAY_ID] = {
        FOLDER_ID: {"/public.md": {"doc_id": KEPT_DOC_ID, "type": "document"}}
    }
    persistence.filemeta_folders[RELAY_ID][FOLDER_ID] = {
        "/scratch/queue/message.md": {"id": KEPT_DOC_ID, "type": "markdown"}
    }
    persistence._build_resource_index(RELAY_ID)

    operation = engine.handle_document_update(
        S3RemoteDocument(RELAY_ID, FOLDER_ID, KEPT_DOC_ID), "edited", "hash"
    )

    assert operation is None
    assert not os.path.exists(mirrored(engine, "public.md"))


def test_an_excluded_destination_is_refused_without_a_file_index_entry(engine):
    persistence = engine.persistence_manager
    persistence.local_file_state[RELAY_ID] = {
        FOLDER_ID: {"/scratch/queue/message.md": {"doc_id": KEPT_DOC_ID, "type": "document"}}
    }
    persistence.filemeta_folders[RELAY_ID][FOLDER_ID] = {}
    persistence._build_resource_index(RELAY_ID)

    operation = engine.handle_document_update(
        S3RemoteDocument(RELAY_ID, FOLDER_ID, KEPT_DOC_ID), "edited", "hash"
    )

    assert operation is None
    assert not os.path.exists(mirrored(engine, "scratch/queue/message.md"))
