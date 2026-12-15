# The problem variants the impact job recomputes, and the lift change that counts as material.
REVENUE_VARIANTS = ["correct", "reseller", "reexport", "clock_skew", "finance", "returned",  # revenue definitions, one problem each
                    "analyst"]  # all problems at once, as the analyst's script measures
EVENT_VARIANTS = ["views", "views_old_name", "purchase_events", "purchase_events_resent"]  # funnel (event-side) definitions
MATERIAL_PP = 0.05   # a lift that moves 5 percentage points changes the story
