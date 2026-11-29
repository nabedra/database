------------------------ MODULE MCIndexLifecycle ------------------------
EXTENDS IndexLifecycle, TLC

CONSTANTS R1, R2, S1, S2, Q1, Q2

MCRanges == {R1, R2}
MCOneRange == {R1}
MCWorkers == {S1, S2}
MCOneWorker == {S1}
MCQueries == {Q1}
MCQueries2 == {Q1, Q2}

\* Each ID can be renamed only within its own role.
MCSymmetry ==
    {rp @@ sp @@ qp : rp \in Permutations(Ranges),
                      sp \in Permutations(Workers), qp \in Permutations(Queries)}
=============================================================================
