#!/usr/bin/env bash
set -euo pipefail

APP_DIR="${APP_DIR:-/opt/victron-ecoflow-grafana}"
CONFIG_FILE="${DELTA_DASHBOARD_ENV:-/etc/ecoflow/delta3max-dashboard.env}"
APPLY_SCRIPT="$APP_DIR/scripts/apply_ecoflow_dashboard_preferences.py"
MODE="${1:-interactive}"

if [[ $EUID -ne 0 ]]; then
  echo "Run with sudo: sudo $0"
  exit 1
fi

if [[ -f "$CONFIG_FILE" ]]; then
  # shellcheck disable=SC1090
  source "$CONFIG_FILE"
fi

DELTA_MAIN_PROFILE="${DELTA_MAIN_PROFILE:-mixed}"
DELTA_MAIN_PROFILE_LABEL="${DELTA_MAIN_PROFILE_LABEL:-Mixed use}"
DELTA_AC_LOAD_LABEL="${DELTA_AC_LOAD_LABEL:-AC loads (varies)}"
DELTA_AC_LOAD_IS_VARIABLE="${DELTA_AC_LOAD_IS_VARIABLE:-true}"
DELTA_USB_C_LABEL="${DELTA_USB_C_LABEL:-USB-C devices}"
DELTA_USB_QC_LABEL="${DELTA_USB_QC_LABEL:-USB accessories}"
DELTA_12V_LABEL="${DELTA_12V_LABEL:-12V DC devices}"
DELTA_AC_INPUT_LABEL="${DELTA_AC_INPUT_LABEL:-Wall outlet}"
DELTA_LOW_BATTERY_PERCENT="${DELTA_LOW_BATTERY_PERCENT:-20}"
DELTA_CRITICAL_BATTERY_PERCENT="${DELTA_CRITICAL_BATTERY_PERCENT:-10}"
DELTA_BACKUP_RESERVE_PERCENT="${DELTA_BACKUP_RESERVE_PERCENT:-20}"
DELTA_HIGH_LOAD_W="${DELTA_HIGH_LOAD_W:-1200}"
DELTA_CRITICAL_LOAD_W="${DELTA_CRITICAL_LOAD_W:-1800}"
DELTA_IDLE_BASELINE_W="${DELTA_IDLE_BASELINE_W:-0}"
DELTA_IDLE_VARIANCE_W="${DELTA_IDLE_VARIANCE_W:-25}"
DELTA_SOLAR1_CONNECTED="${DELTA_SOLAR1_CONNECTED:-false}"
DELTA_SOLAR1_RATED_W="${DELTA_SOLAR1_RATED_W:-0}"
DELTA_SOLAR2_CONNECTED="${DELTA_SOLAR2_CONNECTED:-false}"
DELTA_SOLAR2_RATED_W="${DELTA_SOLAR2_RATED_W:-0}"
DELTA_DASH_REFRESH="${DELTA_DASH_REFRESH:-5s}"
DELTA_DEFAULT_HISTORY="${DELTA_DEFAULT_HISTORY:-now-30m}"
DELTA_SHOW_INTERNAL_LOAD="${DELTA_SHOW_INTERNAL_LOAD:-true}"
DELTA_SHOW_INACTIVE_PORTS="${DELTA_SHOW_INACTIVE_PORTS:-true}"

is_number() {
  [[ "$1" =~ ^[0-9]+([.][0-9]+)?$ ]]
}

ask_text() {
  local prompt="$1" current="$2" answer
  read -r -p "$prompt [$current]: " answer
  printf '%s' "${answer:-$current}"
}

ask_number() {
  local prompt="$1" current="$2" minimum="$3" maximum="$4" answer
  while true; do
    read -r -p "$prompt [$current]: " answer
    [[ -z "$answer" ]] && { printf '%s' "$current"; return; }
    if is_number "$answer" && awk "BEGIN {exit !($answer >= $minimum && $answer <= $maximum)}"; then
      printf '%s' "$answer"
      return
    fi
    echo "Enter a number from $minimum to $maximum."
  done
}

ask_yes_no() {
  local prompt="$1" current="$2" answer suffix
  [[ "$current" == "true" ]] && suffix="Y/n" || suffix="y/N"
  read -r -p "$prompt [$suffix]: " answer
  if [[ -z "$answer" ]]; then
    printf '%s' "$current"
  elif [[ "$answer" =~ ^[Yy]$ ]]; then
    printf 'true'
  else
    printf 'false'
  fi
}

if [[ "$MODE" != "--defaults" && -t 0 ]]; then
  echo
  echo "============================================================"
  echo " DELTA Dashboard Tuning Wizard"
  echo "============================================================"
  echo "Press Enter to keep saved values. These choices only tune"
  echo "labels, thresholds, and visual context. No EcoFlow commands"
  echo "are sent."
  echo

  echo "1) Main DELTA use"
  echo "   1) Home backup"
  echo "   2) Office / entertainment"
  echo "   3) WAVE 2 / climate power"
  echo "   4) Portable / camping"
  echo "   5) Workshop / tools"
  echo "   6) Mixed use"
  read -r -p "Choose [${DELTA_MAIN_PROFILE}]: " answer
  case "${answer:-$DELTA_MAIN_PROFILE}" in
    1|home_backup) DELTA_MAIN_PROFILE=home_backup; DELTA_MAIN_PROFILE_LABEL="Home backup" ;;
    2|office) DELTA_MAIN_PROFILE=office; DELTA_MAIN_PROFILE_LABEL="Office / entertainment" ;;
    3|climate) DELTA_MAIN_PROFILE=climate; DELTA_MAIN_PROFILE_LABEL="WAVE 2 / climate power" ;;
    4|portable) DELTA_MAIN_PROFILE=portable; DELTA_MAIN_PROFILE_LABEL="Portable / camping" ;;
    5|workshop) DELTA_MAIN_PROFILE=workshop; DELTA_MAIN_PROFILE_LABEL="Workshop / tools" ;;
    *) DELTA_MAIN_PROFILE=mixed; DELTA_MAIN_PROFILE_LABEL="Mixed use" ;;
  esac

  echo
  echo "2) AC outlet labeling"
  echo "   You do NOT need to know what is plugged in."
  echo "   1) Keep generic: AC loads (varies)  [recommended]"
  echo "   2) Name a usual AC load"
  echo "   3) Enter another general label"
  read -r -p "Choose [1]: " answer
  case "${answer:-1}" in
    2)
      DELTA_AC_LOAD_IS_VARIABLE=false
      DELTA_AC_LOAD_LABEL="$(ask_text "Usual AC load name" "$DELTA_AC_LOAD_LABEL")"
      ;;
    3)
      DELTA_AC_LOAD_IS_VARIABLE=true
      DELTA_AC_LOAD_LABEL="$(ask_text "General AC outlet label" "$DELTA_AC_LOAD_LABEL")"
      ;;
    *)
      DELTA_AC_LOAD_IS_VARIABLE=true
      DELTA_AC_LOAD_LABEL="AC loads (varies)"
      ;;
  esac

  echo
  echo "3) Optional output group names"
  DELTA_USB_C_LABEL="$(ask_text "USB-C group label" "$DELTA_USB_C_LABEL")"
  DELTA_USB_QC_LABEL="$(ask_text "USB-QC group label" "$DELTA_USB_QC_LABEL")"
  DELTA_12V_LABEL="$(ask_text "12V group label" "$DELTA_12V_LABEL")"

  echo
  echo "4) What should AC input be called?"
  echo "   1) Wall outlet  2) Grid power  3) Shore power"
  echo "   4) Generator    5) Vehicle charging  6) Custom"
  read -r -p "Choose [${DELTA_AC_INPUT_LABEL}]: " answer
  case "$answer" in
    1) DELTA_AC_INPUT_LABEL="Wall outlet" ;;
    2) DELTA_AC_INPUT_LABEL="Grid power" ;;
    3) DELTA_AC_INPUT_LABEL="Shore power" ;;
    4) DELTA_AC_INPUT_LABEL="Generator" ;;
    5) DELTA_AC_INPUT_LABEL="Vehicle charging" ;;
    6) DELTA_AC_INPUT_LABEL="$(ask_text "Custom AC input label" "$DELTA_AC_INPUT_LABEL")" ;;
    "") ;;
    *) echo "Keeping: $DELTA_AC_INPUT_LABEL" ;;
  esac

  echo
  echo "5) Battery reserve and load thresholds"
  DELTA_BACKUP_RESERVE_PERCENT="$(ask_number "Preferred backup reserve percent" "$DELTA_BACKUP_RESERVE_PERCENT" 0 100)"
  DELTA_LOW_BATTERY_PERCENT="$(ask_number "Low battery warning percent" "$DELTA_LOW_BATTERY_PERCENT" 0 100)"
  DELTA_CRITICAL_BATTERY_PERCENT="$(ask_number "Critical battery warning percent" "$DELTA_CRITICAL_BATTERY_PERCENT" 0 100)"
  DELTA_HIGH_LOAD_W="$(ask_number "High output warning watts" "$DELTA_HIGH_LOAD_W" 1 10000)"
  DELTA_CRITICAL_LOAD_W="$(ask_number "Critical output warning watts" "$DELTA_CRITICAL_LOAD_W" 1 10000)"

  echo
  echo "6) Dashboard behavior"
  DELTA_SHOW_INACTIVE_PORTS="$(ask_yes_no "Keep inactive output ports visible as 0 W" "$DELTA_SHOW_INACTIVE_PORTS")"
  DELTA_SHOW_INTERNAL_LOAD="$(ask_yes_no "Show Other / Internal load in breakdowns" "$DELTA_SHOW_INTERNAL_LOAD")"
  echo "   Refresh: 1) 2 seconds  2) 5 seconds  3) 10 seconds"
  read -r -p "Choose [${DELTA_DASH_REFRESH}]: " answer
  case "$answer" in
    1) DELTA_DASH_REFRESH="2s" ;;
    2) DELTA_DASH_REFRESH="5s" ;;
    3) DELTA_DASH_REFRESH="10s" ;;
    "") ;;
  esac
  echo "   Default chart history: 1) 30 minutes  2) 1 hour  3) 3 hours  4) 6 hours"
  read -r -p "Choose [${DELTA_DEFAULT_HISTORY}]: " answer
  case "$answer" in
    1) DELTA_DEFAULT_HISTORY="now-30m" ;;
    2) DELTA_DEFAULT_HISTORY="now-1h" ;;
    3) DELTA_DEFAULT_HISTORY="now-3h" ;;
    4) DELTA_DEFAULT_HISTORY="now-6h" ;;
    "") ;;
  esac

  echo
  read -r -p "Configure advanced solar and idle-draw context? [y/N]: " answer
  if [[ "$answer" =~ ^[Yy]$ ]]; then
    echo "These solar ratings also power the new DELTA Solar Forecast page."
    echo "Use the actual panel nameplate watt rating for each DELTA PV input."
    DELTA_SOLAR1_CONNECTED="$(ask_yes_no "Is Solar 1 connected/used" "$DELTA_SOLAR1_CONNECTED")"
    if [[ "$DELTA_SOLAR1_CONNECTED" == "true" ]]; then
      DELTA_SOLAR1_RATED_W="$(ask_number "Solar 1 rated watts" "$DELTA_SOLAR1_RATED_W" 0 3000)"
    else
      DELTA_SOLAR1_RATED_W=0
    fi
    DELTA_SOLAR2_CONNECTED="$(ask_yes_no "Is Solar 2 connected/used" "$DELTA_SOLAR2_CONNECTED")"
    if [[ "$DELTA_SOLAR2_CONNECTED" == "true" ]]; then
      DELTA_SOLAR2_RATED_W="$(ask_number "Solar 2 rated watts" "$DELTA_SOLAR2_RATED_W" 0 3000)"
    else
      DELTA_SOLAR2_RATED_W=0
    fi
    DELTA_IDLE_BASELINE_W="$(ask_number "Expected idle/internal draw watts" "$DELTA_IDLE_BASELINE_W" 0 1000)"
    DELTA_IDLE_VARIANCE_W="$(ask_number "Extra watts before unusual-draw warning" "$DELTA_IDLE_VARIANCE_W" 0 1000)"
  fi
else
  echo "Creating or applying default EcoFlow dashboard preferences."
fi

if awk "BEGIN {exit !($DELTA_CRITICAL_BATTERY_PERCENT > $DELTA_LOW_BATTERY_PERCENT)}"; then
  temp="$DELTA_CRITICAL_BATTERY_PERCENT"
  DELTA_CRITICAL_BATTERY_PERCENT="$DELTA_LOW_BATTERY_PERCENT"
  DELTA_LOW_BATTERY_PERCENT="$temp"
fi
if awk "BEGIN {exit !($DELTA_HIGH_LOAD_W > $DELTA_CRITICAL_LOAD_W)}"; then
  temp="$DELTA_HIGH_LOAD_W"
  DELTA_HIGH_LOAD_W="$DELTA_CRITICAL_LOAD_W"
  DELTA_CRITICAL_LOAD_W="$temp"
fi

mkdir -p "$(dirname "$CONFIG_FILE")"
temp_file="$(mktemp)"
{
  printf 'DELTA_MAIN_PROFILE=%q\n' "$DELTA_MAIN_PROFILE"
  printf 'DELTA_MAIN_PROFILE_LABEL=%q\n' "$DELTA_MAIN_PROFILE_LABEL"
  printf 'DELTA_AC_LOAD_LABEL=%q\n' "$DELTA_AC_LOAD_LABEL"
  printf 'DELTA_AC_LOAD_IS_VARIABLE=%q\n' "$DELTA_AC_LOAD_IS_VARIABLE"
  printf 'DELTA_USB_C_LABEL=%q\n' "$DELTA_USB_C_LABEL"
  printf 'DELTA_USB_QC_LABEL=%q\n' "$DELTA_USB_QC_LABEL"
  printf 'DELTA_12V_LABEL=%q\n' "$DELTA_12V_LABEL"
  printf 'DELTA_AC_INPUT_LABEL=%q\n' "$DELTA_AC_INPUT_LABEL"
  printf 'DELTA_LOW_BATTERY_PERCENT=%q\n' "$DELTA_LOW_BATTERY_PERCENT"
  printf 'DELTA_CRITICAL_BATTERY_PERCENT=%q\n' "$DELTA_CRITICAL_BATTERY_PERCENT"
  printf 'DELTA_BACKUP_RESERVE_PERCENT=%q\n' "$DELTA_BACKUP_RESERVE_PERCENT"
  printf 'DELTA_HIGH_LOAD_W=%q\n' "$DELTA_HIGH_LOAD_W"
  printf 'DELTA_CRITICAL_LOAD_W=%q\n' "$DELTA_CRITICAL_LOAD_W"
  printf 'DELTA_IDLE_BASELINE_W=%q\n' "$DELTA_IDLE_BASELINE_W"
  printf 'DELTA_IDLE_VARIANCE_W=%q\n' "$DELTA_IDLE_VARIANCE_W"
  printf 'DELTA_SOLAR1_CONNECTED=%q\n' "$DELTA_SOLAR1_CONNECTED"
  printf 'DELTA_SOLAR1_RATED_W=%q\n' "$DELTA_SOLAR1_RATED_W"
  printf 'DELTA_SOLAR2_CONNECTED=%q\n' "$DELTA_SOLAR2_CONNECTED"
  printf 'DELTA_SOLAR2_RATED_W=%q\n' "$DELTA_SOLAR2_RATED_W"
  printf 'DELTA_DASH_REFRESH=%q\n' "$DELTA_DASH_REFRESH"
  printf 'DELTA_DEFAULT_HISTORY=%q\n' "$DELTA_DEFAULT_HISTORY"
  printf 'DELTA_SHOW_INTERNAL_LOAD=%q\n' "$DELTA_SHOW_INTERNAL_LOAD"
  printf 'DELTA_SHOW_INACTIVE_PORTS=%q\n' "$DELTA_SHOW_INACTIVE_PORTS"
} > "$temp_file"
install -m 600 "$temp_file" "$CONFIG_FILE"
rm -f "$temp_file"

set -a
# shellcheck disable=SC1090
source "$CONFIG_FILE"
set +a
python3 "$APPLY_SCRIPT"

echo
echo "Saved dashboard preferences to: $CONFIG_FILE"
echo "Run again anytime:"
echo "  sudo $APP_DIR/scripts/ecoflow-dashboard-wizard.sh"
