# AGENTS.md

Rules for an AI coding agent that works on BeatsCheck, and for the person who runs it. Code written by hand follows
the same rules. Where a change goes and how it is reviewed is in [CONTRIBUTING.md](CONTRIBUTING.md).

BeatsCheck is a Python app with a web interface, shipped as a Docker image. It decodes other people's music files with
ffmpeg to find the damaged ones, and can delete them or move them.

## The pull request goes to `main`

- `main` is the only branch. Start your branch from it, and open the pull request against it.

## Before you write

- Read the code you are going to change, and the code that calls it.
- Do not write a function, a setting or a file path from memory: find it in the code.
- The app has no third-party Python package. Do not add one without an issue first.
- Read the rules for the files you change in [.coderabbit.yaml](.coderabbit.yaml), under `path_instructions`. The
  review of your pull request applies them.
- Make one change. Leave the code that the change does not need as it is: no reformatting, no renaming, no tidying.
- Keep a pull request under about 400 changed lines. Split a larger change into pull requests that each work alone.

## Comments

Add a comment only where a reader would otherwise make a mistake.

- A comment is one or two lines. A docstring is one line.
- It warns about a trap, or it points to related code. It does not say what the next line does, why you chose this
  way, or what the code was before.
- No banners, no section dividers, no `TODO`.
- A longer reason goes in the pull request text, not in the code.

```python
# Bad: it says what the code says
# Loop over the files and check each one

# Good: it warns about a trap
# No delete by default: only an explicit setting or request turns it on
```

A comment, help text, label or test name that does not match the code is a bug. Check each one that you add or change.

## Code

`.coderabbit.yaml` has the rules for each path. The ones that most changes meet:

- Nothing is deleted or moved by default. Code that deletes or moves a file runs only on an explicit setting or
  request.
- Validate and limit every request input before you use it: query values, the JSON body, `Content-Length`, headers.
- Do not edit `CHANGELOG.md`, `.release-please-manifest.json`, `VERSION`, or the version line in
  `docs/installation.md`. A release writes them.
- Write the code yourself. Do not copy code from another project.

## Tests

- A change to what the app does comes with a test. A bug fix comes with a test that fails without the fix.
- A test runs the app's real code and checks what a user would see: a page's text, a file that moved or stayed, a log
  line. It does not copy the code under test, and it does not put a stand-in in its place.
- Prove each new test: take your change out, see the test fail, put the change back.
- A test never runs real ffmpeg on a real library path, and never uses the network. A stand-in is for those only,
  never for the code under test.

## Before you open the pull request

1. Run the checks. They need Python and Node:

   ```bash
   pip install flake8 pytest
   flake8 . --count --select=E9,F63,F7,F82 --show-source --statistics
   flake8 . --count --max-complexity=25 --max-line-length=127 --statistics
   python -m pytest tests/ -q
   node --check app/static/app.js
   ```

2. Get a second review of the finished diff. Start a new session, or a second agent, that has not seen your work. Give
   it the diff, this file and `.coderabbit.yaml`. Do not give it your notes or your reasoning. Ask it for real
   failures only: an input or a state, and the wrong result that a user would see.

3. Reproduce each failure it reports, then fix it. If you leave one, say why in the pull request.

4. Read your whole diff once more. Take out debug output, every change that the pull request does not need, and every
   comment over two lines.

5. Fill in the pull request template.

## The pull request

- The title follows Conventional Commits: `fix: …` or `feat: …`, with a scope where it helps, as in `fix(sync): …`.
  After the prefix it says in plain words what a user gets. A pull request of one commit gives that commit the same
  subject. The release notes are written from it.
- The text says what changes and how you tested it, in a few lines.
- The commits and the text describe the change and nothing else: no tool signature, no `Co-authored-by` line for a
  tool, no link to a chat session.
