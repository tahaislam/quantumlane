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

   Several routes or stops: `routes=1,2&stops=0001,0002`. Every route must also be listed in
   `QL_MIWAY_ROUTES`, or its buses will all show as "not in live tracking".
4. Copy `miway_rides.yaml` to `<config>/packages/`, and enable packages in
   `configuration.yaml`:

   ```yaml
   homeassistant:
     packages: !include_dir_named packages
   ```
5. In the file, replace `notify.YOUR_NOTIFY_SERVICE` (3 places) with your notify service, or
   a notify group to reach several phones.
6. Restart HA, then set *Ride days* and the four window times. Until you do, it uses
   Mon-Fri, 07:00-09:00 and 14:00-18:00.
7. Check that `binary_sensor.miway_live_data` is on. If it is off, the token, URL or feed is
   wrong; HA's log says which.

## What you get

| Message | Meaning |
|---|---|
| `… CANCELLED` | MiWay marked the trip cancelled |
| `… will NOT stop at <stop>` | The bus runs but skips your stop (closure, detour). Once per day |
| `… 12 min late, now 07:37` | Sent again only when the delay reaches 15, 20, 30… minutes |
| `… 4 min EARLY, now 07:21` | Leaves 3 or more minutes before schedule |
| `… not showing in live tracking` | Should be on the road but isn't in the feed. **It may still come**: tracking could have failed |
| MiWay's own text | A service alert for your route that names your stop, or no stop |
| `MiWay alerts are blind right now` | No fresh data, so silence means nothing |

- Each item is sent once. Anything already wrong when a window opens is sent at that moment.
- At 20:30 before a ride day you get tomorrow's bus times.
- Turn on *Pause MiWay alerts* for holidays. HA doesn't know the holiday calendar.

**Limits.** A bus that starts its trip at or near your stop can't be flagged as "not showing"
until about 5 minutes after it was due to start. From MiWay publishing to your phone takes
up to about 2-3 minutes. Don't rely on it as the only check when it really matters.

## Dashboard card

```yaml
type: vertical-stack
cards:
  - type: markdown
    title: MiWay
    content: >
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
      - input_text.miway_ride_days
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
