from rope.base.change import ChangeSet
from rope.base.resources import File

class Project:
    def __init__(
        self,
        projectroot: str,
        fscommands: None = None,
        ropefolder: str | None = ".ropeproject",
        *,
        source_folders: list[str],
    ) -> None: ...
    def get_file(self, path: str) -> File: ...
    def do(self, changes: ChangeSet) -> None: ...
    def close(self) -> None: ...
