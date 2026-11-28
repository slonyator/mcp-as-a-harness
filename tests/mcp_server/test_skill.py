import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension

from mcp_harness.contract import SKILL_FILE, SKILL_NAME, SKILL_URI
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import SKILLS_DIR

pytestmark = pytest.mark.asyncio


def _client() -> Client[FastMCPTransport]:
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    return Client(FastMCPTransport(create_server()), extensions=extensions)


async def test_list_skills_includes_task_processing() -> None:
    client = _client()
    async with client:
        skills = await client.list_skills()

    matching = [skill for skill in skills if skill.uri == SKILL_URI]
    assert len(matching) == 1
    assert matching[0].frontmatter.name == SKILL_NAME
    assert matching[0].frontmatter.description


async def test_read_skill_returns_shipped_file() -> None:
    client = _client()
    async with client:
        skill = await client.read_skill(SKILL_URI)

    shipped = (SKILLS_DIR / SKILL_NAME / SKILL_FILE).read_bytes()
    assert skill.files[SKILL_FILE] == shipped
