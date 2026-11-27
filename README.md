# UK Rail Schedule API

The UK Rail Schedule API is a service that provides access to detailed UK train schedules from Network Rail's Integrated Train Planning System (ITPS).

The service
- Loads data from a SCHEDULE feed file in json format
- Loads Very Short Term Planning (VSTP) updates from Network Rail's STOMP messaging service
- Collects TRUST train movements from `TRAIN_MVT_ALL_TOC`, retaining normalized ScotRail events only
- Consumes Train Describer C-class messages from the RDM Kafka `TD_ALL_SIG_AREA` topic, retaining current berth positions only
- Consumes Darwin RDM Push Port updates, retaining the latest actual and forecast timings per service stop
- Downloads Network Rail's SMART berth reference daily to map TD berth steps to STANOX
- Responds to http requests from clients for information on train schedules 

If you want
- to be able find information on train schedules (both permanent and VSTP) based on headcode (aka signalling id), train uid and filtered by date, location or operating company, or
- a database of train schedules 

Then this service could be for you.




## Setup

### What you will need

- Credentials to access the Network Rail data feeds. If you don't already have one, you can apply for one here: https://publicdatafeeds.networkrail.co.uk/ntrod/welcome

- The latest release of uk-rail-schedule-api from the [releases page](https://github.com/andrewl/uk-rail-schedule-api/releases/latest)

### Configuring

- Copy config.yaml.example to config.yaml and update with your Network Rail data feed username and password
- All of the other options have usable defaults, you can override them if necessary in your config.yaml 

### Running

You'll need to download a copy of the Network Rail Schedule Feed and save it as schedule.json. The file is available, gzipped at the following url (you'll need to be logged in with your network rail account to access it): https://publicdatafeeds.networkrail.co.uk/ntrod/CifFileAuthenticate?type=CIF_ALL_FULL_DAILY&day=toc-full

Once you've downloaded your initial schedule file, you'll just need to uncompress it with gzip and ensure the file is called schedule.json (or whatever you might have changed it to in your config.yaml)

Run the service

    ./uk-rail-schedule-api

This will load the schedules into the database from the schedule.json and listen for updates from the VSTP STOMP service. The loading of the schedules can take some time (up to 30 minutes), but during this time the service will still respond to http requests - albeit just on the data that has been loaded up until that time.

As soon as the service is started the the service will log message to the location specified in config.yaml (by default stderr)

## Container diagram

![Container diagram of UK Rail Schedule API](./docs/container.png) 

## API Reference

### Schedules endpoint

/schedules/{identifierType}/{identifier} - returns a JSON array of schedules running today matching the given identifier. The identifier can either be
- A headcode (also known as a signalling id) 
- A train uid (also known as a CIF train uid)

You can further filter on location, date or train operating code by adding one or more of the following query string parameters
- location - If specified, only return schedules that will pass through the location with a matching [TIPLOC](https://wiki.openraildata.com/index.php/Identifying_Locations
)
- date - A date, in the form YYYY-MM-DD, that the schedule will run on. If this is not specified then the API will only return schedules for today's date

- atoc - If specified, only return schedules that match the train operating company's [cod](https://wiki.openraildata.com/index.php?title=TOC_Codes) (this can be useful as headcodes are not globally unique - they can be used by multiple operators on the same day, referring to different trains)


The `/schedules` endpoint returns an array of schedules. Any applicable overlays
received from the VSTP service are applied to the schedules returned.

The Docker `syncd` service consumes VSTP and TRUST through one Network Rail
STOMP connection with separate subscriptions. TRUST listens to
`TRAIN_MVT_ALL_TOC`, correlates activations and movement reports, stores
normalized ScotRail-only movement data in the configured database, and retains
it for `TRUST_MOVEMENT_RETENTION_DAYS` (7 days by default). The movement
endpoint is `/api/movements/{trainuid|headcode}/{identifier}?date=YYYY-MM-DD`;
headcode lookups are returned only when the headcode identifies one train on
that service date. Optional `location=TIPLOC` and
`events=DEPARTURE,ARRIVAL,PASS` parameters restrict the result to a movement at
a specific timetable stop. The API maps TIPLOC to STANOX so a caller can match
an event to one leg instead of reusing a train-wide latest event at every stop.

The STOMP client sends and expects 15-second heartbeats. It uses durable,
individually acknowledged subscriptions for both VSTP and TRUST; each frame is
acknowledged only after it has been processed and persisted. Configure
`NR_STOMP_CLIENT_ID` to a stable ID unique to this running consumer. If it is
blank, the Network Rail login is used. Configure distinct
`NR_STOMP_VSTP_SUBSCRIPTION` and `NR_STOMP_TRUST_SUBSCRIPTION` names for the
durable subscriptions. If dev and live share one Network Rail login, give each
instance its own `NR_STOMP_CLIENT_ID` and feed subscription names. Different
accounts can use the defaults because the client ID defaults to the account
login.

Transient connection failures retry with exponential backoff from one second
to a 30-second cap. Explicit authentication and authorization failures are
logged with separate `failure_class` values and stop the STOMP consumer rather
than retrying indefinitely; after correcting credentials or feed access,
restart `syncd`. The web and syncd health endpoints indicate process/database
health and do not by themselves confirm a current STOMP subscription.

`/api/movements/{trainuid|headcode}/{identifier}/route?date=YYYY-MM-DD` returns
all retained actual movement reports for an unambiguous service, ordered by
actual time. Clients can align these STANOX reports to the service's ordered
schedule locations to show its last reported route position and stop-by-stop
actual times. Ambiguous identifiers return an empty movement list and a
`match_confidence` value indicating the ambiguity.

The `syncd` container also consumes Train Describer C-class CA, CB, and CC
messages from Kafka. It keeps only the latest train-description occupancy for
each area and berth, rather than storing the high-volume raw event stream.
Configure `TD_URL`, `TD_GROUP`, `TD_USER`, and `TD_PASSWORD` in the parent RSM
`.env`; `TD_TOPIC` defaults to `TD_ALL_SIG_AREA`. Start or rebuild the containers
from this directory with `docker-compose --env-file ../.env up -d --build syncd web`
so Compose passes the TD settings into `syncd`. Use a different Kafka group for
each environment that needs a complete copy of the stream; consumers sharing a
group divide partitions between themselves.

`/api/td/positions/{headcode}` returns current berth records with event times
and age in seconds. A berth is a signalling location, not a geographic
coordinate; mapping berths to stations or track positions is a separate step.
The consumer stores current occupancy only, so it begins learning positions as
new TD steps arrive and its state warms after startup.
The API also downloads the Network Rail SMART supporting file once per day
using the existing `NR_STOMP_LOGIN` and `NR_STOMP_PASSWORD`; it retries every
15 minutes if a download fails. SMART transition rows map a TD area and berth
step to STANOX, and the schedule feed's TIPLOC reference supplies the station
description. This is a Network Rail supporting file, not an additional RDM
Kafka subscription.

The `syncd` container can also consume Darwin Push Port from RDM. Set
`DARWIN_URL`, `DARWIN_GROUP`, `DARWIN_USER`, and `DARWIN_PASSWORD` in the API
`.env`; the default topic is
`prod-1010-Darwin-Train-Information-Push-Port-IIII2_0-JSON`, overridable with
`DARWIN_TOPIC`. Only the latest arrival, departure, and pass actual/forecast
timings for ScotRail schedules are retained for each UID, date, and TIPLOC,
using the existing timetable database to filter the national feed. The route
`/api/darwin/trainuid/{uid}/route?date=YYYY-MM-DD` returns those normalized
records for timetable overlays.

### Health checks and recovery

Both `web` and `syncd` expose `/healthz`, which checks that the process can
reach its configured database. Docker checks these endpoints every 30 seconds
and marks a container unhealthy after three failed checks. The web container
waits for `syncd` to become healthy on initial startup. These probes deliberately
do not test RDM, STOMP, Kafka, or Darwin feed availability: an upstream feed
interruption must not take the timetable API offline or discard data already in
the database.

The Darwin consumer reconnects with exponential backoff (up to one minute), so
the announced 22:00–23:00 maintenance window on Thursday 12 November 2026
should appear as a temporary Darwin data freshness gap while existing schedule
and movement data remain available. Check `syncd` logs and the Darwin route data
freshness after the feed returns; a healthy `/healthz` only confirms API and
database readiness, not that every upstream feed is current.

An optional host-side recovery timer is provided for installations using this
repository at `/usr/local/bin/otw/uk-rail-schedule-api`. Install it with:

```sh
sudo install -m 0644 misc/uk-rail-schedule-api-recovery.service /etc/systemd/system/
sudo install -m 0644 misc/uk-rail-schedule-api-recovery.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now uk-rail-schedule-api-recovery.timer
```

It checks every two minutes, restarts only containers Docker has marked
unhealthy, and enforces a ten-minute recovery cooldown. If the host MySQL socket
is missing it waits instead of restarting containers. If the socket exists on
the host but is absent inside a container (for example, after MySQL recreates
the socket), it recreates `web` and `syncd` to refresh their bind mounts. This
timer is not enabled automatically by Compose and feed silence alone never
triggers recovery. Adjust `WorkingDirectory` and `ExecStart` in the unit files
if the repository is installed elsewhere.

The structure is similar to that described [here](https://wiki.openraildata.com/index.php?title=Schedule_Records) with the following differences

1. the schedule_segment and new_schedule_segments are flattened into the main schedule structure
2. the service adds a number of additional fields for convenience as follows

- Source - Either "Feed" for the schedule file, "Feed,VSTP" for a schedule in the feed file that's been subsequently overlayed by a VSTP schedule, or "VSTP" for a schedule that was created during the VSTP.
- CIFTrainCategoryDescription - A description of the train category from https://wiki.openraildata.com/index.php?title=CIF_Codes
- CIFOperatingCharacteristicsDescription - A comma separated list of operating characteristics from https://wiki.openraildata.com/index.php?title=CIF_Codes
- CIFPowerTypeDescription - A description of the power type of the train from https://wiki.openraildata.com/index.php?title=CIF_Codes
- TrainStatusDescription - A description of the train's status from https://wiki.openraildata.com/index.php?title=CIF_Codes
- CIFTimingLoadDescription - A description of the train's timing load from https://wiki.openraildata.com/index.php?title=CIF_Codes
- AtocCodeDescription - The name of the Train Operating Company
- TimeOfDepartureFromOriginTS - Unix timestamp indicating the train's departure time at it's origin
- TimeOfArrivalAtDestinationTS - Unix timestamp indicating the train's arrival time at it's destination
- Origin - Description of the origin station
- Destination - Description of the destination station

### Status endpoint

`/api/status/` returns schedule-source counts and the latest available freshness
details for the data stored by the API. Depending on which feeds have been
configured and received, this includes the CIF schedule file timestamp, VSTP
updates, TRUST movement captures and event times, Darwin actual/forecast update
times, and current TD positions. Missing timestamps mean no matching data is
currently stored; they do not indicate whether a feed collector is connected.

### Refresh endpoint

/refresh - refreshes the database from the schedule json.

### Examples

    http://127.0.0.3333/schedules/headcode/AB91

Returns the schedules running today with the headcode AB91

    http://127.0.0.3333/schedules/trainuid/AB91?location=IPSWICH

Returns the schedules running today with the train uid of ZX12345 that passes through Ipswich

## Schedule format

The physical format of a Schedule varies between the Schedule JSON and the VSTP messages. Whilst they share many common fieldnames the structure is different.

### Schedule feed structure

![Physical format of Schedule from Schedule Feed JSON](./docs/schedule-json.png) 


### VSTP feed structure

![Physical format of Schedule from VSTP](./docs/vstp-json.png) 

### Schedule returned by API

The UK Rail Schedule API delivers schedule information in a simplified form, but maintains all of the existing fields

![Physical format of Schedule from API](./docs/api-json.png) 

## Additional Information

- There is a wealth of information about feeds, schedules and other UK railway information over at the [Open Rail Data Wikiurl](https://wiki.openraildata.com/index.php)
- The API supports SQLite for standalone development and MySQL for the Docker deployment.
- For the Docker deployment, set `SCHEDULE_DB_DSN` to a GORM MySQL DSN to use the host's MySQL server. The Compose file mounts `/var/run/mysqld` read-only so containers can use the local Unix socket without exposing MySQL on the network. When `SCHEDULE_DB_DSN` is empty, the API continues to use the SQLite file under `DATA_DIR`.
- It's important to regularly update the schedule data by re-running the Data Loader mode with the latest Network Rail schedule JSON file. The
- The API provides detailed information about train schedules to assist developers and applications in accessing and utilizing this data efficiently.

**Note:** This API is intended for informational and development purposes only and is not affiliated with or endorsed by Network Rail. Network Rail's data usage terms and conditions apply.

## Building from Source

@todo
