# Home Assistant: MiWay ride alerts

`miway_rides.yaml` is a Home Assistant package (2024.10 or newer). It tells your phone when
something is wrong with the next buses at your stops, during the hours you ride.

```
MiWay GTFS-RT ──(1 min)──► QuantumLane ──(HA polls, 1 min)──► Home Assistant ──► phone
```

HA only makes outbound calls; nothing connects into your home network. It tracks buses, not
people.

> **Keep your routes and stops out of this repository.** It is public, and together with a
> time window they say where someone is and when. They go in HA's `secrets.yaml` only.

## Setup

1. Enable MiWay on the QuantumLane box: `docs/RUNBOOKS.md#miway-enable`.
2. Find your stop numbers. They are on the bus stop sign, four digits, leading zeros
   included. Each direction has its own stop.
3. Add to HA's `secrets.yaml`, replacing everything in `<>`:

   ```yaml
   miway_auth: "Bearer <QL_PRIVATE_API_TOKEN>"
   miway_outbound_url: "https://quantumlane.io/api/v1/private/miway/status?routes=<route>&stops=<stop>&min_delay_minutes=10"
   miway_return_url: "https://quantumlane.io/api/v1/private/miway/status?routes=<route>&stops=<stop>&min_delay_minutes=10"
   miway_tomorrow_url: "https://quantumlane.io/api/v1/private/miway/schedule?routes=<route>&stops=<stop>&after=07:00&before=09:00"
   ```

   Several routes or stops: `routes=1,2&stops=0001,0002`.
4. Copy `miway_rides.yaml` to `<config>/packages/`, and enable packages in
   `configuration.yaml`:

   ```yaml
   homeassistant:
     packages: !include_dir_named packages
   ```
5. In the file, replace `notify.YOUR_NOTIFY_SERVICE` (2 places) with your notify service, or
   a notify group to reach several phones.
6. Restart HA. Switch on your ride days and set the four window times. Anything left unset
   falls back to Mon-Fri, 07:00-09:00 and 14:00-18:00.
7. Check that `binary_sensor.miway_live_data` is on. If it stays off, open the URL with the
   token to see why (HA itself logs nothing useful):

   ```bash
   curl -s -H "Authorization: Bearer <token>" "<the URL>"
   ```

   `Not Found` = wrong token. `no boardable service…` = that route doesn't pick up at that
   stop, or the schedule isn't loaded yet.
8. Look at `sensor.miway_outbound` once and compare its `departures` with the timetable at
   your stop. This is the only check that you picked the stop for the right direction.

## What you get

| Message | Meaning |
|---|---|
| `… CANCELLED` | MiWay marked the trip cancelled |
| `… will NOT stop at <stop>` | This bus runs but skips your stop (detour) |
| `No route … buses are stopping at <stop>` | Every upcoming bus skips it (closed stop). Once per day |
| `… 12 min late, now 07:37` | Sent again only when the delay reaches 15, 20, 30… minutes |
| `… 4 min EARLY, now 07:21` | Due within 10 minutes and 3 or more minutes ahead of schedule |
| `… no bus assigned in live tracking` | Its trip should have started but no bus is on it. **It may still come**: tracking could have failed |
| MiWay's own text | A service alert for your route that names your stop, or no stop. Sent again if MiWay rewrites it |
| `No route … buses are scheduled at <stop> today` | Holiday or changed timetable |
| `No fresh bus data …`, then `Bus data is back.` | Silence means nothing until it's back |

- Too many "early" messages? Add `&min_early_minutes=5` to the status URLs, or `=0` to turn
  them off. Predictions run early: roughly 4 in 10 of these buses end up under 2 minutes early.
- Each item is sent once. Anything already wrong when a window opens is sent at that moment.
- At 20:30 before a ride day you get tomorrow's bus times.
- Turn on *Pause MiWay alerts* for holidays; it wins over every mode. HA doesn't know the
  holiday calendar.
- Alerts cover buses due in the next 60 minutes, so near the end of a window you may hear
  about a later bus. Change it with `&lookahead_minutes=30` in the status URLs.

**Limits.** A bus that starts its trip at or near your stop can't be flagged as "no bus
assigned" until about 3 minutes after it was due to start. From MiWay publishing to your phone takes
up to about 2-3 minutes. HA can't tell whether a push reached the phone. Don't rely on it as the only check when it really matters.

## Dashboard card

```yaml
type: vertical-stack
cards:
  - type: markdown
    title: MiWay
    content: |
      {% if not is_state('binary_sensor.miway_live_data', 'on') %}⚠️ **No live data**{% endif %}

      {% for name, s in [('Outbound', 'sensor.miway_outbound'), ('Return', 'sensor.miway_return')] %}
      **{{ name }}**

      {% for d in (state_attr(s, 'departures') or [])[:3] %}
      - {{ d.predicted_local or d.scheduled_local }} · {{ d.headsign }} ({{ d.status | replace('_', ' ') }})
      {% endfor %}
      {% for i in state_attr(s, 'items') or [] %}
      - ⚠️ {{ i.text }}
      {% endfor %}

      {% endfor %}
  - type: entities
    entities:
      - input_select.miway_alert_mode
      - input_boolean.miway_pause
      - input_boolean.miway_ride_mon
      - input_boolean.miway_ride_tue
      - input_boolean.miway_ride_wed
      - input_boolean.miway_ride_thu
      - input_boolean.miway_ride_fri
      - input_boolean.miway_ride_sat
      - input_boolean.miway_ride_sun
      - input_datetime.miway_morning_start
      - input_datetime.miway_morning_end
      - input_datetime.miway_afternoon_start
      - input_datetime.miway_afternoon_end
```

The two status sensors change every minute. To keep the history database small:

```yaml
recorder:
  exclude:
    entities: [sensor.miway_outbound, sensor.miway_return]
```
