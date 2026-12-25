# The skill

A short guide that teaches your agent to compare tables. It's part of compara, so it always matches the version you have.

```sh
compara skill
```

This prints it. Many agents need no more than that. Tell yours to run `compara skill` before it compares two tables.

## Install it

To have your agent find it by itself, save it where the agent looks for skills:

```sh
mkdir -p .agents/skills/compara
compara skill > .agents/skills/compara/SKILL.md
```

| Agent | Folder in your project |
|---|---|
| Codex, Gemini CLI, Cline, Kilo and others | `.agents/skills/compara` |
| Claude Code | `.claude/skills/compara` |
| Continue | `.continue/skills/compara` |

Save it again after you update compara.

## What's in it

[SKILL.md](../../skills/compara/SKILL.md) is one page: how to choose the key, how to read the counts, which option changes the answer, and what an error means.
