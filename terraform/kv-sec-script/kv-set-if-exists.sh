#!/usr/bin/env bash
set -euo pipefail

VAULT="${1:?Usage: $0 <vault-name> <secrets.env>}"
FILE="${2:?Usage: $0 <vault-name> <secrets.env>}"

DRY_RUN="${DRY_RUN:-0}"       # set DRY_RUN=1 to preview
SKIP_EMPTY="${SKIP_EMPTY:-1}" # skip NAME= (empty) when 1

while IFS= read -r LINE || [[ -n "${LINE:-}" ]]; do
  LINE="${LINE%$'\r'}"                         # strip CR
  [[ -z "${LINE//[[:space:]]/}" ]] && continue # blank
  [[ "${LINE:0:1}" == "#" || "${LINE:0:1}" == ";" ]] && continue

  [[ "$LINE" == export\ * ]] && LINE="${LINE#export }"

  # split on first '='
  NAME="${LINE%%=*}"
  VALUE="${LINE#*=}"

  # trim name
  NAME="$(echo -n "$NAME" | xargs)"

  # strip optional surrounding quotes from value
  VALUE="${VALUE%\"}"; VALUE="${VALUE#\"}"
  VALUE="${VALUE%\'}"; VALUE="${VALUE#\'}"

  if [[ "$SKIP_EMPTY" == "1" && -z "$VALUE" ]]; then
    echo "↷ skipping $NAME (empty value)"
    continue
  fi

  if az keyvault secret show --vault-name "$VAULT" --name "$NAME" >/dev/null 2>&1; then
    if [[ "$DRY_RUN" == "1" ]]; then
      echo "DRY: would set $NAME"
    else
      az keyvault secret set --vault-name "$VAULT" --name "$NAME" --value "$VALUE" >/dev/null
      echo "✔ updated $NAME"
    fi
  else
    echo "✖ $NAME not found in $VAULT (placeholder missing). Refusing to create." >&2
    exit 1
  fi
done < "$FILE"
