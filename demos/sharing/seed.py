"""Build the demo's database, files and sharing set-up.

Run by run.sh the first time the demo starts. Everything it makes lives in
workspace/, so deleting that directory resets the demo.
"""

import asyncio
import io
import sqlite3
from pathlib import Path

import yaml
from datasette.app import Datasette
from PIL import Image, ImageDraw

from datasette_acl.grants import Principal, grant
from datasette_files import create_file, create_source

HERE = Path(__file__).parent
WORKSPACE = HERE / "workspace"
DB_PATH = WORKSPACE / "newsdesk.db"
INTERNAL_PATH = WORKSPACE / "internal.db"


def picture(text, colour):
    """A small labelled PNG, so thumbnails are easy to tell apart."""
    image = Image.new("RGB", (480, 320), colour)
    draw = ImageDraw.Draw(image)
    draw.rectangle([16, 16, 464, 304], outline="white", width=4)
    draw.text((40, 140), text, fill="white", font_size=34)
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


async def main():
    WORKSPACE.mkdir(exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE stories (
            id INTEGER PRIMARY KEY,
            headline TEXT NOT NULL,
            reporter TEXT,
            photo TEXT,
            what_this_row_shows TEXT
        )
        """)
    conn.commit()
    conn.close()

    config = yaml.safe_load((HERE / "datasette.yaml").read_text())
    ds = Datasette([str(DB_PATH)], internal=str(INTERNAL_PATH), config=config)
    await ds.invoke_startup()

    async def add(source, filename, owner, state, content, content_type="image/png"):
        file = await create_file(
            ds,
            source=source,
            filename=filename,
            content=content,
            content_type=content_type,
            owner_id=owner,
            state=state,
        )
        return file.id

    # --- The newsroom library: shared files reach every signed-in user ---
    globe = await add(
        "newsroom",
        "daily-planet-globe.png",
        "clark",
        "shared",
        picture("Daily Planet globe", "#1d4ed8"),
    )
    farm = await add(
        "newsroom",
        "kent-farm.png",
        "clark",
        "private",
        picture("Kent farm (private)", "#b45309"),
    )
    await add(
        "newsroom",
        "smallville-notes.txt",
        "clark",
        "private",
        b"Notes from Smallville. Not ready to share.\n",
        "text/plain",
    )
    city_hall = await add(
        "newsroom",
        "city-hall.png",
        "lois",
        "shared",
        picture("City Hall", "#047857"),
    )
    await add(
        "newsroom",
        "interview-notes.txt",
        "lois",
        "private",
        b"Interview notes. Lois only.\n",
        "text/plain",
    )
    await add(
        "newsroom",
        "metropolis-skyline.png",
        "jimmy",
        "shared",
        picture("Metropolis skyline", "#7c3aed"),
    )
    wayne = await add(
        "newsroom",
        "wayne-tower.png",
        "bruce",
        "shared",
        picture("Wayne Tower", "#111827"),
    )
    # A file made by a plugin rather than a person has no owner
    await add(
        "newsroom",
        "wire-feed.csv",
        None,
        "shared",
        b"time,headline\n09:00,Markets open higher\n09:30,Mayor to speak at noon\n",
        "text/csv",
    )

    # --- A project source that Lois created for an investigation ---
    await create_source(
        ds,
        slug="lexcorp-investigation",
        label="LexCorp investigation",
        owner_id="lois",
        audience="collaborators",
        default_state="shared",
    )
    lexcorp = await add(
        "lexcorp-investigation",
        "lexcorp-tower.png",
        "lois",
        "shared",
        picture("LexCorp Tower", "#b91c1c"),
    )
    await add(
        "lexcorp-investigation",
        "foia-response-01.txt",
        "lois",
        "shared",
        b"FOIA response 2026-0142: land purchases near the harbour.\n",
        "text/plain",
    )
    await add(
        "lexcorp-investigation",
        "source-identity.txt",
        "lois",
        "private",
        b"The name of the source. Lois only, even within the project.\n",
        "text/plain",
    )
    # Lois added Clark as a collaborator who can also upload
    await grant(
        ds,
        "file-source",
        "lexcorp-investigation",
        principal=Principal.actor("clark"),
        role="Editor",
        by_actor="lois",
    )

    rows = [
        (
            "Daily Planet turns 85",
            "clark",
            globe,
            "Shared in the newsroom library: every signed-in user sees it",
        ),
        (
            "Harvest festival returns to Smallville",
            "clark",
            farm,
            "Private: Clark sees it with a badge, everyone else sees 'File not shared with you'",
        ),
        (
            "City Hall budget vote",
            "lois",
            city_hall,
            "Shared in the newsroom library: every signed-in user sees it",
        ),
        (
            "LexCorp land deals",
            "lois",
            lexcorp,
            "Shared in a collaborators-only source: only Lois and Clark see it",
        ),
        (
            "Wayne Enterprises gala",
            "bruce",
            wayne,
            "Shared by a Gotham Gazette reporter: 'members' means everyone signed in",
        ),
        (
            "From the archive",
            "jimmy",
            "df-00000000000000000000000000",
            "A file ID that belongs to no file: 'File not found' for everyone",
        ),
    ]
    await ds.get_database("newsdesk").execute_write_many(
        "INSERT INTO stories (headline, reporter, photo, what_this_row_shows) "
        "VALUES (?, ?, ?, ?)",
        rows,
    )
    print("Seeded", DB_PATH)


if __name__ == "__main__":
    asyncio.run(main())
