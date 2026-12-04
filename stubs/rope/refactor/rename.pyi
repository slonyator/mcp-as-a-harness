from rope.base.change import ChangeSet
from rope.base.project import Project
from rope.base.resources import File

class Rename:
    def __init__(
        self, project: Project, resource: File, offset: int | None
    ) -> None: ...
    def get_changes(self, new_name: str, *, resources: list[File]) -> ChangeSet: ...
