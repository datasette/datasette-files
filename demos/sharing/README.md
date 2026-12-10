# Ownership and sharing demo

A small newsroom instance for trying out who can see which files. It uses
[datasette-debug-gotham](https://github.com/datasette/datasette-debug-gotham)
so you can switch between six people without passwords, plus datasette-acl
for collaborators and datasette-agent for chat attachments.

## Running it

It runs straight from sibling checkouts of the plugins, so it expects
`datasette-acl` and `datasette-debug-gotham` to be checked out next to this
repository, plus `datasette-agent-file-attachments`: a checkout or worktree
of datasette-agent on its `file-attachments` branch. From the root of this
repository:

```bash
demos/sharing/run.sh
```

That uses `uv run --with-editable` for each plugin, so a change to any of
them shows up the next time you restart. It serves on http://localhost:8642/
and seeds itself the first time. Delete `newsdesk.db`, `internal.db` and
`files/` inside `demos/sharing/workspace/` to reset it.

Use the **User Switch** box at the bottom right of any page to change who
you are. Its first choice, "Signed out (no actor)", shows you the site as a
logged-out visitor.

The agent chat uses the `gpt-5.4-mini` model with your stored `llm` OpenAI
key. Pick the `echo` model for a chat that makes no API calls.

## Who is who

| Person | Newsroom | Role in this demo |
|---|---|---|
| clark | Daily Planet | owns a private photo; collaborator on Lois's project |
| lois | Daily Planet | created and owns the "LexCorp investigation" source |
| jimmy | Daily Planet | an ordinary member |
| bruce | Gotham Gazette | an ordinary member; cannot create sources |
| alfred | Gotham Gazette | files admin: sees everything, can reassign files |
| selina | Gotham Gazette | an ordinary member with no files |

## What to look at

**The stories table** at `/newsdesk/stories`. The `photo` column holds file
IDs. The last column says what each row demonstrates. Compare it as Clark,
Jimmy and logged out:

| Row | Clark | Lois | Jimmy, Bruce | Alfred | Signed out |
|---|---|---|---|---|---|
| 1, 3, 5: shared in the newsroom library | yes | yes | yes | yes | not shared |
| 2: Clark's private photo | yes, with a "Private" badge | not shared | not shared | yes | not shared |
| 4: shared in Lois's collaborators-only source | yes | yes | not shared | yes | not shared |
| 6: an ID that belongs to no file | not found | not found | not found | not found | not found |

"Not shared" means the cell shows the file's ID and "File not shared with
you". "Not found" means it shows the ID and "File not found".

**A file's page.** As Clark, click the "Private" badge on row 2, share the
file, then look at the table as Jimmy. Make it private again and Jimmy
loses it at once. The page also has the transfer form and the history.

**The files index** at `/-/files`. Each person sees only the sources they
can use, and counts of the files they can see. Jimmy cannot tell that
"LexCorp investigation" exists.

**A project source.** As Lois, open "LexCorp investigation" and its
settings. "Manage who this source is shared with" is the datasette-acl page
where Clark is listed. Try adding Jimmy as a Viewer, or widening the
audience to all members. As Clark or Jimmy, use "Create a source" to make
your own; Bruce is not allowed to.

**Attaching a file to a row.** As any signed-in user, edit a story and use
"Change file". The picker lists the files you can see. Choosing one of your
private files asks whether to share it.

**The owners page** at `/-/files/owners`, as Alfred. It shows how many files
each person owns and how many are private, and can reassign all of one
person's files.

**Agent attachments** at `/-/agent`. Start a chat and use the paperclip to
attach an image. It is stored as a private file owned by you in the "Agent
attachments" source: nobody else can open it, and nobody else can attach it
to their own chat.
