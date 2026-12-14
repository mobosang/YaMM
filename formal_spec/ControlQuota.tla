---- MODULE ControlQuota ----
\* Generated from scenarios.py. Scenario boundaries are in the audit.
VARIABLES budget, used, stage
vars == <<budget, used, stage>>

TypeOK ==
    /\ budget \in {"one", "two", "zero"}
    /\ used \in {"one", "two", "zero"}
    /\ stage \in {"check", "discover", "move", "none"}

Init == budget = "two" /\ used = "zero" /\ stage = "none"

StartDiscoverTwo ==
    /\ budget = "two" /\ used = "zero"
    /\ budget' = "one" /\ used' = "one" /\ stage' = "discover"

StartCheckTwo ==
    /\ budget = "two" /\ used = "zero"
    /\ budget' = "one" /\ used' = "one" /\ stage' = "check"

StartMoveTwo ==
    /\ budget = "two" /\ used = "zero"
    /\ budget' = "one" /\ used' = "one" /\ stage' = "move"

StartDiscoverOne ==
    /\ budget = "one" /\ used = "one"
    /\ budget' = "zero" /\ used' = "two" /\ stage' = "discover"

StartCheckOne ==
    /\ budget = "one" /\ used = "one"
    /\ budget' = "zero" /\ used' = "two" /\ stage' = "check"

StartMoveOne ==
    /\ budget = "one" /\ used = "one"
    /\ budget' = "zero" /\ used' = "two" /\ stage' = "move"

Rest0 ==
    /\ budget = "zero"
    /\ UNCHANGED <<budget, used, stage>>

Next ==
    \/ StartDiscoverTwo
    \/ StartCheckTwo
    \/ StartMoveTwo
    \/ StartDiscoverOne
    \/ StartCheckOne
    \/ StartMoveOne
    \/ Rest0

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

NoCapacityAfterTwo == ~(used = "two" /\ budget = "one")
NoFreeSecondStart == ~(used = "two" /\ budget = "two")
====
