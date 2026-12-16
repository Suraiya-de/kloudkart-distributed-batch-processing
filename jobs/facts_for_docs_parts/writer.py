# Writes the collected tables to evidence/findings/<env>/facts_for_docs.txt and returns the path.
import os  # folder creation and path joining


def write_facts(s, out: list[str]) -> str:  # saves the text file and returns its path
    """Writes the collected tables to facts_for_docs.txt in the findings evidence folder and returns that path."""
    out_dir = os.path.join(s.evidence_dir, "findings", s.env)  # evidence folder for this environment
    os.makedirs(out_dir, exist_ok=True)  # creates it if needed
    path = os.path.join(out_dir, "facts_for_docs.txt")  # the output file
    with open(path, "w", encoding="utf-8") as fh:  # opens it for writing
        fh.write("\n".join(out) + "\n")  # one table per line group, ending with a newline
    return path  # lets the caller print where it went
