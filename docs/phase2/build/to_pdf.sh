#!/bin/bash
# Export a .docx to PDF with Pages: to_pdf.sh in.docx out.pdf
set -e
IN="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
OUT="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"
rm -f "$OUT"
osascript <<EOF
tell application "Pages"
  set d to open POSIX file "$IN"
  delay 2
  export d to POSIX file "$OUT" as PDF
  close d saving no
end tell
EOF
ls -la "$OUT"
