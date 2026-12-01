# Nabedra agent workflow

Read and follow the [Nabedra change skill](.agents/skills/nabedra-change/SKILL.md) before making changes.

- **Wait asynchronously.** The lead hands long CI and subagent waits to a completion event or background watcher, records the SHA, run or task link, and pending decision, then continues independent work or yields until notified. The lead also avoids sleeping or polling when a delegate is doing the waiting.
- **Own the merge.** When authorized to merge, resume on completion and merge promptly once the required reviews and checks pass. Diagnose and resolve failed or inconclusive checks within scope. Escalate unresolved gates with evidence and complete the post-merge steps after landing.
- **OpenAI models only.** Resolve technical questions from the repository, evidence, or an available delegate. Make routine decisions within scope. Ask the user only for decisions they own, required approval, or information only they can supply. Keep progress updates concise and focused on outcomes.
