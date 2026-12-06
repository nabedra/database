# Code review
If the bug is simple you can go directly to where the bug is and fix it outright. If the bug is multipart, or you are making an implementation (most of the time it will be a form of this), you shall do the orchestration that we talked about in the `SKILL.md`. Use different seeds and try to use comprehensive use of simulators, digital twins or test setups when available.

Cover the main use cases, the edge cases and the interactions of desired behaviour in the tests; do the code review after the core of the design review has been made.

For most of the testing, especially compute-related stuff, you should use the local resources avilable in the laptop you're run on. You can additionally make use of selected APIs, which for now is only AWS S3. If you have to spawn many VMs to test out connectivity guarantees and the like, run it locally on Docker containers or with other tools you like.

After you finish the code review, update the `STATUS.md` with the new status of what you found.

# Github Actions
Make all GH Actions manual. It is explicitly forbidden to run a GH Action after commit, PR (creation, merge, etc.). Only those called manually should be executed. This is because an agentic workflow is likely going to produce many PRs and commits and merges during the implementation and fixing, and this would produce many unnecessary CI runs. 

The length of a GH Action should be relatively small, like some minutes. For more complex setups where we need to run a number of machines and perform interactions between the machines, prefer to run the test locally.