# Home Assistant: GO commute alerts

`go_commute.yaml` is a Home Assistant package. It polls QuantumLane's private GO routes
and pushes disruptions on chosen GO lines to your phone, gated by your alarm and/or
office days. It also puts tomorrow's trains on a dashboard.

```
Metrolinx GTFS-RT ──(1 min)──► QuantumLane (Hetzner) ──(HA polls, 1 min)──► Home Assistant ──► phone
```

HA only makes outbound HTTPS calls. Nothing needs to reach into your home network.

## Setup

1. On the QuantumLane box, set `QL_GO_API_KEY` and `QL_PRIVATE_API_TOKEN` in `.env`
   (see `docs/RUNBOOKS.md#go-transit-enable`).
2. In HA `secrets.yaml`:
   ```yaml
   quantumlane_go_auth: "Bearer <QL_PRIVATE_API_TOKEN>"
   ```
3. Copy `go_commute.yaml` to `<config>/packages/` and enable packages in
   `configuration.yaml` (`homeassistant: packages: !include_dir_named packages`).
4. Replace the placeholders `sensor.YOUR_PHONE_next_alarm` and
   `notify.mobile_app_YOUR_PHONE` (Companion app: enable the *Next alarm* sensor).
5. Set your stations in the `rest:` URLs. The defaults are Meadowvale (`MD`) and Union (`UN`) on
   Milton (`MI`), with alerts for `MI,LW`. Stops accept a stop_id or a name fragment.
6. Restart HA. Check *Developer tools → States → sensor.go_disruptions*.

## Alert modes (`input_select.go_alert_mode`)

| Mode | Alerts are pushed when… |
|---|---|
| Always | any time |
| Alarm days | 45 min before your next alarm, until N hours (default 12) after it rings |
| Office days | on listed weekdays (`input_text.go_office_days`) between start and end times |
| Alarm or office days | either of the above (default) |
| Off | never (the dashboard still updates) |

A 21:00 "tomorrow" briefing (first trains, alarm time, anything already announced)
goes out when tomorrow counts as a commute day under the same mode.

## What gets pushed

- **New** items only. Each item has a stable id: `cancel:<trip>`, `delay:<trip>:<band>`,
  `alert:<id>`. A delay re-notifies only when it crosses into a higher band
  (5/10/15/20/30/45/60/90/120 min). Notifications share a tag, so the latest replaces
  the previous one.
- **A stale-feed warning.** If GO data is more than 5 min old during your window, you get
  "GO alerts are blind right now". With polling, silence only counts as good news while
  `feed_ok` is true.
- After an HA restart or API blip, items that were already active are not re-sent.
  Trade-off: an item that first appears during that same minute is also skipped.

## API reference (private, token-gated, not in `/api/docs`)

`GET /api/v1/private/go/disruptions`

| Param | Default | |
|---|---|---|
| `lines` | `MI,LW` | GO line codes (`route_short_name`) |
| `stops` | – | Keep only trips still due at these stops; also include alerts at these stops |
| `min_delay_minutes` | 10 | Delay threshold |
| `horizon_hours` | 36 | Include alerts whose active period starts within this horizon |
| `include_network_alerts` | true | Alerts that name no route/stop/trip |

Response fields: `count`, `ids`, `fingerprint`, `feed_ok`, `feeds`, `summary`, `items[]`.
Each item has a `text` field, a ready-to-send notification line.

`GET /api/v1/private/go/schedule?line=MI&from=MD&to=UN[&date=YYYY-MM-DD][&after=HH:MM][&before=HH:MM]`

Returns the planned trips (default date: tomorrow, Toronto time) with `departs_local`, `arrives_local`, and
`minutes`. A wrong or missing token returns 404, the same as a path that doesn't exist.

## Dashboard card (example)

```yaml
type: vertical-stack
cards:
  - type: markdown
    title: GO now
    content: >
      {% if not is_state('binary_sensor.go_feed_ok', 'on') %}⚠️ **Feed stale: check the GO app**{% endif %}

      {{ state_attr('sensor.go_disruptions', 'summary') }}
  - type: markdown
    title: GO tomorrow
    content: >
      **{{ state_attr('sensor.go_tomorrow_first_train', 'weekday') }}** to Union:
      {% for t in state_attr('sensor.go_tomorrow_first_train', 'trips') or [] %}
      {{ t.departs_local }} → {{ t.arrives_local }} ({{ t.minutes }} min){% if not loop.last %} · {% endif %}
      {% endfor %}

      Home: {% for t in (state_attr('sensor.go_tomorrow_trains_home', 'trips') or [])[:6] %}{{ t.departs_local }}{% if not loop.last %}, {% endif %}{% endfor %}
  - type: entities
    entities:
      - input_select.go_alert_mode
      - input_text.go_office_days
      - binary_sensor.go_alert_window
```

Tip: `items` can get large. Add `sensor.go_disruptions` to `recorder: exclude:` to
keep it out of the history database.
