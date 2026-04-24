"""Parse basedpyright --outputjson and emit GitHub Actions annotations."""
import json
import sys

data = json.load(sys.stdin)
summary = data.get("summary", {})

print("Files analyzed : " + str(summary.get("filesAnalyzed", 0)))
print("Errors         : " + str(summary.get("errorCount", 0)))
print("Warnings       : " + str(summary.get("warningCount", 0)))
print("Informations   : " + str(summary.get("informationCount", 0)))

for d in data.get("generalDiagnostics", []):
    severity = d.get("severity", "info").lower()
    # basedpyright severities: error, warning, information
    annotation = "error" if severity == "error" else "warning"
    file = d.get("file", "")
    line = d.get("range", {}).get("start", {}).get("line", 0) + 1
    col = d.get("range", {}).get("start", {}).get("character", 0) + 1
    rule = d.get("rule", "")
    message = d.get("message", "").replace("\n", " ")
    print("::{} file={},line={},col={}::[{}] {}".format(annotation, file, line, col, rule, message))

sys.exit(0 if summary.get("errorCount", 0) == 0 else 1)
