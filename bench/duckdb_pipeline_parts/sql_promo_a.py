# SQL text for the first half of the promotion report: excluded days, the season macro and the comparison windows.
from kloudkart import config as C  # project constants (dark days and history bounds)


def promo_a() -> str:  # excluded days, season macro and windows
    """Builds SQL for excluded days, a season macro, and each promotion's window plus weekly baseline windows."""
    dark = ", ".join(f"DATE '{d}'" for d in C.DARK_DAYS)  # SQL list of the dark days
    return (  # the SQL is the concatenation of the lines below
        "\n        CREATE TABLE excluded AS\n"  # creates the days excluded from baselines
        "          SELECT DISTINCT unnest(generate_series(starts_at::DATE,\n"  # promotion days: every date a promotion covers
        "                 (ends_at - INTERVAL 1 SECOND)::DATE,"  # (continued) up to the last second of the end
        " INTERVAL 1 DAY))::DATE d FROM promos\n"  # rest of the same SQL line
        f"          UNION SELECT unnest([{dark}]);\n"  # plus the dark days
        "        CREATE MACRO season(x) AS CASE WHEN month(x) = 12 AND day(x) <= 24 THEN 'peak'\n"  # creates the season macro
        "                                       WHEN month(x) = 1 AND day(x) <= 10 THEN 'lull'\n"  # peak season: 1 to 24 December
        "                                       ELSE 'normal' END;\n"  # lull: 1 to 10 January
        "        CREATE TABLE windows AS\n"  # every other day is normal
        "          SELECT promo_code, category, starts_at, ends_at, 0 AS off FROM promos\n"  # creates the comparison windows
        "          UNION ALL\n"  # the promotions' own windows with offset 0
        "          SELECT p.promo_code, p.category, p.starts_at +"  # and the same windows shifted by whole weeks
        " to_days(k * 7), p.ends_at + to_days(k * 7), k * 7\n"  # rest of the same SQL line
        "          FROM promos p, (SELECT unnest([-5,-4,-3,-2,-1,1,2,3,4,5]) k)\n"  # shifted by minus 5 to plus 5 weeks
        "          WHERE (p.starts_at + to_days(k * 7))::DATE BETWEEN"  # that start inside the history period
        f" DATE '{C.HISTORY_START}' AND DATE '{C.HISTORY_END}'\n"  # rest of the same SQL line
        "            AND season((p.starts_at + to_days(k * 7))::DATE) ="  # in the same season as the promotion
        " season(p.starts_at::DATE)\n"  # rest of the same SQL line
        "            AND (p.starts_at + to_days(k * 7))::DATE NOT IN (SELECT d FROM excluded);\n"  # and not on an excluded day
    )  # end of the SQL text
