# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""CG-13 `rustfs_disaster` profile plan, independent verifier and report.

Every image-mode repetition runs six fenced zero-quorum scenarios: managed and
unmanaged groups after log reclamation, before topology publication and after
it. Each scenario starts a fresh deployment, offers its share of the profile's
measured traffic, drains archive coverage, permanently fences and erases every
old voter disk, restores every group from RustFS on new disks and identities,
then restarts the fresh quorum on its retained disks.

This module never provisions, signals or deletes anything. It plans cohorts,
replays retained raw evidence with an independent counter model and writes the
profile report that plan.py checks. A missing observation refuses; it is never
counted as zero. The scenario drivers that produce the evidence are separate.
"""
import hashlib
import json
import math
import re
from pathlib import Path
import shutil
from types import SimpleNamespace

import cell_group_campaign as campaign
from cell_group_resources import Engine, save
from raft_run import decode_json, read_json, require

PROFILE = 'rustfs_disaster'
SCENARIOS = (
    {'name': 'managed-reclaimed', 'namespace': 'managed', 'publication': 'none'},
    {'name': 'managed-unpublished', 'namespace': 'managed', 'publication': 'unpublished'},
    {'name': 'managed-published', 'namespace': 'managed', 'publication': 'published'},
    {'name': 'unmanaged-reclaimed', 'namespace': 'unmanaged', 'publication': 'none'},
    {'name': 'unmanaged-unpublished', 'namespace': 'unmanaged', 'publication': 'unpublished'},
    {'name': 'unmanaged-published', 'namespace': 'unmanaged', 'publication': 'published'},
)
# Scenario drivers own provisioning, fencing and erasure. Each takes the
# scenario context and writes evidence.json and ledger.jsonl into its
# directory. Preflight refuses, after validating the frozen plan, until every
# scenario has one.
DRIVERS = {}
# Every driver-owned container carries this label; an active one refuses preflight.
DRIVER_LABEL = 'io.cellar.dr.run'


def register_drivers():
    """Delivered drivers, imported lazily because they import this module."""
    import cell_group_disaster_managed as managed
    import cell_group_disaster_unmanaged as unmanaged
    from cell_group_disaster_docker import DockerPlatform
    from cell_group_disaster_managed_docker import ManagedDockerPlatform

    factories = {'managed': managed.drive(ManagedDockerPlatform), 'unmanaged': unmanaged.drive(DockerPlatform)}
    for spec in SCENARIOS:
        DRIVERS[spec['name']] = factories[spec['namespace']]

WRITE_FRACTION = 0.8
OUTCOMES = {'acknowledged', 'refused', 'ambiguous', 'failed'}
SUMMED = ('lost_acknowledged_effects', 'duplicate_mutations', 'stale_strong_reads', 'double_writers',
          'unexpected_errors', 'unjoined_owners', 'old_token_acceptances', 'old_host_restart_acceptances',
          'peer_seed_bytes', 'restored_receipt_callbacks')
MINIMUM = ('erased_voter_disks', 'restored_cells')
MAXIMUM = ('peak_rss_limit_ratio',)
SCOPE = ('Local containers on one Docker engine for unmanaged recovery and paired engines for managed '
         'recovery. Independent hosts, zones, Amazon S3 behavior and service-level recovery time are unmeasured.')
EVIDENCE = ('format platform scenario namespace publication image_mode owner network executable_sha256 groups '
            'transition archive authority restore resources stops errors')
# Only Docker deployments qualify. Development platforms simulate hosts and
# declare budgets, so their runs are never campaign evidence.
PLATFORM = 'docker'
DEVELOPMENT_PLATFORMS = ('native-development',)


def fields(value, names, label):
    require(isinstance(value, dict) and set(value) == set(names.split()), f'invalid {label} fields')
    return value


def count(value, label):
    require(type(value) is int and value >= 0, f'invalid {label}')
    return value


def identity(value, label):
    require(isinstance(value, str) and 0 < len(value) <= 256 and value.strip() == value, f'invalid {label}')
    return value


def array(value, label):
    require(isinstance(value, list), f'invalid {label} list')
    return value


def validate_profile(profile):
    """Structural limits of this adapter; plan.py freezes the catalog itself."""
    require(profile['id'] == PROFILE, 'disaster adapter received another profile')
    require(profile['topology'] == 'local_containers', 'Docker engines cannot prove independent failure domains')
    require(profile['voters'] == 3 and profile['nodes'] >= profile['voters'], 'disaster restore requires RF3 voters')
    require(len(profile['occupancies']) == 1 and profile['gate_occupancies'] == profile['occupancies'],
            'disaster cohorts gate exactly one frozen occupancy')
    occupancy = profile['occupancies'][0]
    require(occupancy >= 2 and profile['cells'] % occupancy == 0 and profile['cells'] // occupancy >= 2,
            'disaster population must fill at least two splittable groups')
    require(profile['duration_seconds'] % len(SCENARIOS) == 0, 'measured traffic must divide across scenarios')
    require(profile['offered_requests_per_second'] > 0, 'disaster scenarios need offered traffic')
    require(profile['historical_control'] is False and profile['ratios'] == {},
            'disaster profile has no historical or ratio control')
    require(all(len(bounds) == 1 for bounds in profile['checks'].values()), 'each disaster gate has one bound')
    return profile


# Cell-group ranges partition cells by the SHA-256 of their routing preimage,
# not by name (`cellar_logic::cell_group::CellId::routing_preimage`). Every
# driver deploys this frozen namespace, so the layout below is the one its
# directory routes, as `raft_groups.Layout` models for occupancy campaigns.
ROUTE_DOMAIN = b'cellar-cell-route-1\0'
NAMESPACE = bytes([2] * 16)


def cell_names(cells):
    return [f'Counter:c{index:05}' for index in range(cells)]


def routing_key(cell):
    name = cell.encode()
    return hashlib.sha256(ROUTE_DOMAIN + NAMESPACE + len(name).to_bytes(4, 'big') + name).digest()


def routing_order(cells):
    """The order in which cell-group ranges partition these cells."""
    return sorted(cells, key=routing_key)


def plan(settings, profile):
    validate_profile(profile)
    occupancy = profile['occupancies'][0]
    seconds = profile['duration_seconds'] // len(SCENARIOS)
    arrivals = math.ceil(profile['offered_requests_per_second'] * seconds)
    subnets = list(campaign.network_pool(settings['network_cidr']).subnets(new_prefix=24))
    total = profile['repetitions'] * len(profile['image_modes']) * len(SCENARIOS)
    require(len(subnets) >= total, 'network pool cannot cover every fresh scenario deployment')
    cells = routing_order(cell_names(profile['cells']))
    result = []
    # Repetitions are one-based, matching the acceptance report's cohort keys.
    for repetition in range(1, profile['repetitions'] + 1):
        for image in profile['image_modes']:
            scenarios = []
            for spec in SCENARIOS:
                ordinal = len(result) * len(SCENARIOS) + len(scenarios)
                owner = hashlib.sha256(f"{settings['run_id']}:disaster:{ordinal}".encode()).hexdigest()[:24]
                scenarios.append({**spec, 'reclaimed': spec['publication'] == 'none', 'load_seconds': seconds,
                                  'arrivals': arrivals, 'owner': owner, 'subnet': str(subnets[ordinal]),
                                  'seed': settings['workload']['seed'] + repetition})
            result.append({'ordinal': len(result), 'repetition': repetition, 'image_mode': image,
                           'occupancy': occupancy, 'cells': profile['cells'], 'nodes': profile['nodes'],
                           'voters': profile['voters'], 'rate': profile['offered_requests_per_second'],
                           'write_fraction': WRITE_FRACTION,
                           'split': {'group': 0, 'pivot': cells[occupancy // 2]}, 'scenarios': scenarios})
    return result


def preflight(settings, profile, engine=None):
    """Validate the plan and every driver, then the engine, the source and the image.

    Nothing is created. The result keeps what `verify` and `export` read.
    """
    planned = plan(settings, profile)
    if not DRIVERS:
        register_drivers()
    missing = [spec['name'] for spec in SCENARIOS if spec['name'] not in DRIVERS]
    require(not missing, 'rustfs_disaster scenario drivers are unfinished (' + ', '.join(missing)
            + '); the plan is valid and no resources were created')
    require(all(getattr(DRIVERS[spec['name']], 'platform', None) == PLATFORM for spec in SCENARIOS),
            'every campaign driver must deploy on the Docker platform; development platforms never qualify')
    from cell_group_disaster_managed_docker import preflight as preflight_replacement, replacement_engine
    replacement_engine(settings)  # Validate both engine identities before either Docker API is used.
    engine = engine or Engine(settings['context'], settings['engine_id'])
    labels = ('io.cellar.mr14.run', DRIVER_LABEL)
    vm = campaign.engine_info(engine, profile['nodes'], settings['network_cidr'], labels=labels)
    build = campaign.image_build(settings, engine, 'cellar-perf-cell-group')
    replacement = preflight_replacement(settings, profile['nodes'], build, labels)
    return {'profile': profile, 'cohorts': planned, 'build': build, 'vm': vm, 'replacement': replacement,
            'source_manifest': campaign.source_manifest(), 'profiles_sha256': settings['profiles_sha256']}


def run(settings, checked, output, record):
    """Run every planned scenario on its own fresh deployment; stop at the first failure.

    A failed scenario keeps its directory and its cohort stays in the record,
    which remains incomplete. `verify` refuses such a run; nothing is deleted.
    """
    def persist():
        save(output / 'campaign.json', record)

    try:
        for cohort in checked['cohorts']:
            require(checked['source_manifest'] == campaign.source_manifest(), 'source changed between cohorts')
            directory = output / f"cohort-{cohort['ordinal']:03}"
            directory.mkdir(mode=0o700)
            row = {'plan': cohort, 'completed': False, 'scenarios': {}}
            record['cohorts'].append(row)
            persist()
            for spec in cohort['scenarios']:
                target = directory / f"scenario-{spec['name']}"
                target.mkdir(mode=0o700)
                row['scenarios'][spec['name']] = 'started'
                persist()
                DRIVERS[spec['name']](SimpleNamespace(settings=settings, preflight=checked, cohort=cohort,
                                                      scenario=spec, directory=target))
                row['scenarios'][spec['name']] = 'completed'
                persist()
            row['completed'] = True
            persist()
        record['completed'] = True
    except BaseException as error:
        record['failure_type'] = type(error).__name__
        raise
    finally:
        persist()
        save(output / 'receipt.json', {'format': 1, 'artifacts': campaign.artifacts(output)})
    return verify(output)


def stop(record):
    """Join owned containers from an interrupted campaign using its saved plan."""
    from cell_group_disaster_managed_docker import replacement_engine
    from raft_disaster import owned_container

    require(record['format'] == 1 and record['profile'] == PROFILE, 'different disaster campaign')
    settings, checked = record['settings'], record['preflight']
    planned = plan(settings, checked['profile'])
    require(planned == checked['cohorts'], 'retained disaster plan differs')
    rows = record['cohorts']
    require([row['plan'] for row in rows] == planned[:len(rows)], 'retained disaster cohort differs')
    started = []
    for row in rows:
        scenarios = row['plan']['scenarios']
        require(set(row['scenarios']) <= {spec['name'] for spec in scenarios}
                and all(status in ('started', 'completed') for status in row['scenarios'].values()),
                'retained disaster scenario differs')
        started.extend(spec for spec in scenarios if spec['name'] in row['scenarios'])

    if not started:
        return []
    source = Engine(settings['context'], settings['engine_id'])
    source.bind()
    replacement = None
    if any(spec['namespace'] == 'managed' for spec in started):
        replacement = replacement_engine(settings)
        target = checked['replacement']
        require(target['context'] == replacement.context and target['engine_id'] == replacement.identity,
                'replacement engine differs from retained preflight')
        replacement.bind()

    joined = []
    for spec in started:
        owner = spec['owner']
        engines = (replacement, source) if spec['namespace'] == 'managed' else (source,)
        label = f'{DRIVER_LABEL}={owner}'
        for engine in engines:
            engine.bind()
            present = engine.invoke('ps', '-q', '--no-trunc', '--filter', 'label=' + label).split()
            for container in present:
                require(re.fullmatch(r'[0-9a-f]{64}', container), 'invalid Docker container ID')
                state = owned_container(engine.invoke, container, owner)['State']
                if state['Running']:
                    engine.invoke('stop', '--time', '60', container)
                require(not owned_container(engine.invoke, container, owner)['State']['Running'],
                        'owned disaster container did not join')
                joined.append({'context': engine.context, 'scenario': spec['name'], 'container': container})
    return joined


def trace(seed, name, arrivals, cells):
    """Frozen open-loop arrivals; a driver cannot choose easier cells or reads."""
    rows = []
    for index in range(arrivals):
        value = hashlib.sha256(f'{seed}:{name}:{index}'.encode()).digest()
        cell = cells[int.from_bytes(value[:8], 'big') % len(cells)]
        write = int.from_bytes(value[8:16], 'big') < WRITE_FRACTION * 2**64
        rows.append((cell, 'write' if write else 'read'))
    return rows


def read_ledger(path):
    events, last = [], 0
    with Path(path).open() as stream:
        for number, line in enumerate(stream, 1):
            event = decode_json(line)
            require(isinstance(event, dict) and event.get('order') == number, 'ledger order gap or reordering')
            clock = count(event.get('monotonic_ns'), 'ledger clock')
            require(clock >= last, 'ledger clock moved backwards; stamp events under the ledger lock')
            last = clock
            events.append(event)
    return events


def layout(cohort, scenario, record):
    """Validate source and split ranges, listed in routing order.

    Returns the fenced source histories, the old histories allowed to
    acknowledge each cell's load writes and every old history. An unpublished
    child never serves application writes; a published child may.
    """
    cells = routing_order(cell_names(cohort['cells']))
    occupancy, nodes = cohort['occupancy'], range(1, cohort['nodes'] + 1)

    def group(row, expected, label):
        fields(row, 'history cells voters', label)
        identity(row['history'], label + ' history')
        require(row['cells'] == expected, label + ' range differs from the frozen layout')
        voters = array(row['voters'], label + ' voters')
        require(len(voters) == 3 and len(set(voters)) == 3 and all(type(n) is int and n in nodes for n in voters),
                label + ' needs three distinct voters')
        return row

    rows = array(record['groups'], 'source groups')
    require(len(rows) == cohort['cells'] // occupancy, 'source layout omits a group')
    groups = [group(row, cells[index * occupancy:(index + 1) * occupancy], 'source group')
              for index, row in enumerate(rows)]
    histories = {row['history']: row for row in groups}
    require(len(histories) == len(groups), 'source groups reuse a history')
    writers = {cell: {row['history']} for row in groups for cell in row['cells']}
    transition = record['transition']
    if scenario['publication'] == 'none':
        require(transition is None, 'stable scenario recorded a transition')
        return histories, writers, set(histories)
    fields(transition, 'parent pivot children published', 'transition')
    parent = groups[cohort['split']['group']]
    require(transition['parent'] == parent['history'] and transition['pivot'] == cohort['split']['pivot'],
            'transition differs from the frozen split')
    require(transition['published'] is (scenario['publication'] == 'published'),
            'transition publication state differs from the scenario')
    middle = parent['cells'].index(transition['pivot'])
    rows = array(transition['children'], 'split children')
    require(len(rows) == 2, 'a split has exactly two children')
    children = [group(row, cells, 'split child') for row, cells in
                zip(rows, (parent['cells'][:middle], parent['cells'][middle:]))]
    lineage = {row['history']: row for row in children}
    require(len(lineage) == 2 and not set(lineage) & set(histories), 'split children reuse a history')
    old = {*histories, *lineage}
    if scenario['publication'] == 'unpublished':
        return histories, writers, old
    for row in children:
        for cell in row['cells']:
            writers[cell].add(row['history'])
    sources = {key: row for key, row in histories.items() if key != parent['history']}
    sources.update(lineage)
    return sources, writers, old


def authority(events, cohort):
    """Launch and fence witness: no new writer may start before old ones are gone."""
    last, old, new, escaped, inventory, fenced, probes = 0, {}, {}, {}, None, {}, {}
    restarted, gone = set(), None
    for event in array(events, 'authority witness'):
        require(isinstance(event, dict), 'invalid authority event')
        kind, clock = event.get('event'), count(event.get('monotonic_ns'), 'authority clock')
        require(clock >= last, 'authority witness is not time ordered')
        last = clock
        if kind == 'launch':
            fields(event, 'event monotonic_ns generation container volume node', 'launch')
            generation, node = event['generation'], event['node']
            require(type(generation) is int and generation in (0, 1) and type(node) is int
                    and 1 <= node <= cohort['nodes'], 'invalid launch slot')
            volumes = {row['volume'] for row in (*old.values(), *new.values(), *escaped.values())}
            require(identity(event['container'], 'container') not in old | new | escaped
                    and identity(event['volume'], 'volume') not in volumes, 'launch reused a container or disk')
            if generation == 0 and inventory is not None:
                # An old-generation writer outside the fenced inventory escaped the fence.
                escaped[event['container']] = {'volume': event['volume'], 'node': node}
                continue
            target = old if generation == 0 else new
            require(node not in {row['node'] for row in target.values()}, 'two launches share a node slot')
            if generation == 1 and gone is None:
                # Complete the erasure and refused restart proof before admitting a replacement.
                gone = {key for key, row in fenced.items() if row['container_absent'] and row['disk_absent']
                        and probes.get(key) is False}
            target[event['container']] = {'volume': event['volume'], 'node': node}
        elif kind == 'inventory':
            fields(event, 'event monotonic_ns generation containers', 'inventory')
            require(inventory is None and event['generation'] == 0 and type(event['generation']) is int and not new,
                    'inventory must precede new launches')
            rows = array(event['containers'], 'inventory containers')
            inventory = {fields(row, 'container volume', 'inventory row')['container']: row['volume'] for row in rows}
            require(len(inventory) == len(rows) and inventory == {key: row['volume'] for key, row in old.items()},
                    'inventory differs from every old launch')
        elif kind == 'fenced':
            fields(event, 'event monotonic_ns container volume container_absent disk_absent', 'fence')
            require(inventory is not None and inventory.get(event['container']) == event['volume']
                    and event['container'] not in fenced, 'fence outside the exact old inventory')
            require(type(event['container_absent']) is bool and type(event['disk_absent']) is bool, 'invalid fence proof')
            fenced[event['container']] = event
        elif kind == 'restart_probe':
            fields(event, 'event monotonic_ns container accepted', 'restart probe')
            require(event['container'] in fenced and event['container'] not in probes
                    and type(event['accepted']) is bool, 'restart probe outside a fenced writer')
            probes[event['container']] = event['accepted']
        elif kind == 'restart':
            fields(event, 'event monotonic_ns container', 'restart')
            require(event['container'] in new, 'retained restart outside the new generation')
            restarted.add(event['container'])
        else:
            raise ValueError('unknown authority event')
    require(inventory is not None and len(old) == len(new) == cohort['nodes'],
            'every node slot needs one old and one new voter')
    require(set(probes) == set(inventory), 'every fenced writer needs an old-host restart probe')
    require(restarted == set(new), 'every new voter needs a retained restart')
    erased = {row['volume'] for row in fenced.values() if row['container_absent'] and row['disk_absent']}
    return {'old': old, 'new': new, 'escaped': escaped,
            'first_new': min(e['monotonic_ns'] for e in events if e.get('event') == 'launch' and e['generation'] == 1),
            'erased_voter_disks': len(erased), 'double_writers': len(escaped) + len(set(inventory) - gone),
            'old_host_restart_acceptances': sum(probes.values())}


def ledger_history(events, cohort, scenario, first_new, platform):
    """Validate the offered history and return its invocations and completions."""
    cells = cell_names(cohort['cells'])
    known, enrolled, invoked, completed = set(cells), set(), {}, {}
    windows, offered, unexpected = [], {}, 0
    require(events and events[0].get('event') == 'platform', 'ledger does not declare its platform')
    for event in events:
        kind = event.get('event')
        if kind == 'platform':
            fields(event, 'order monotonic_ns event platform', 'ledger platform')
            require(event['order'] == 1 and event['platform'] == platform,
                    'ledger platform differs from its evidence')
        elif kind == 'enroll':
            fields(event, 'order monotonic_ns event cell outcome value', 'enrollment')
            require(event['cell'] in known and event['cell'] not in enrolled and not invoked,
                    'enrollment outside setup')
            require(event['outcome'] == 'acknowledged' and event['value'] == 0, 'unacknowledged or nonzero enrollment')
            enrolled.add(event['cell'])
        elif kind == 'window':
            fields(event, 'order monotonic_ns event edge', 'load window')
            require([row['edge'] for row in windows] + [event['edge']] == ['start', 'stop'][:len(windows) + 1],
                    'load window must start once and stop once')
            require(event['edge'] == 'start' or all(row['id'] in completed for row in invoked.values()
                                                    if row['phase'] == 'load'), 'load stopped before it drained')
            windows.append(event)
        elif kind in ('invoke', 'reject'):
            operation, phase = event.get('operation'), event.get('phase')
            names = {'write': 'identity delta', 'read': 'consistency', 'replay': 'identity of'}.get(operation)
            require(names is not None and phase in ('load', 'restored'), 'unknown operation or phase')
            fields(event, 'order monotonic_ns event id cell phase operation ' + names
                   + (' index' if phase == 'load' else ''), 'invocation')
            require(identity(event['id'], 'operation id') not in invoked and event['cell'] in enrolled,
                    'duplicate offered identity or unenrolled cell')
            require(len(windows) == 1 if phase == 'load' else len(windows) == 2 and event['monotonic_ns'] > first_new,
                    'operation outside its measured or restored phase')
            require(kind == 'invoke' or phase == 'load', 'only the load generator can reject an arrival')
            if operation == 'write':
                require(event['delta'] == 1 and type(event['delta']) is int, 'counter writes use unit deltas')
                identity(event['identity'], 'command identity')
            elif operation == 'read':
                require(event['consistency'] == 'linearizable', 'reads are strong reads')
            else:
                require(phase == 'restored', 'receipt replay outside restoration')
            if phase == 'load':
                index = count(event['index'], 'arrival index')
                require(index not in offered, 'arrival offered twice')
                offered[index] = (event['cell'], operation)
            invoked[event['id']] = event
            if kind == 'reject':
                completed[event['id']] = {'outcome': 'rejected'}
        elif kind == 'complete':
            source = invoked.get(event.get('id'))
            require(source is not None and event['id'] not in completed, 'completion without one invocation')
            require(source['phase'] == 'restored' or len(windows) == 1, 'load completion outside its window')
            if event.get('outcome') == 'acknowledged':
                extra = {'write': 'value version durability history token', 'read': 'value version history',
                         'replay': 'value durability history'}[source['operation']]
                fields(event, 'order monotonic_ns event id outcome ' + extra, 'acknowledgement')
                count(event['value'], 'counter value')
                if source['operation'] != 'replay':
                    require(count(event['version'], 'counter version') > 0, 'counter version must be nonzero')
            else:
                fields(event, 'order monotonic_ns event id outcome', 'completion')
                require(event['outcome'] in OUTCOMES, 'unknown outcome')
                unexpected += event['outcome'] == 'failed'
            completed[event['id']] = event
        else:
            raise ValueError('unknown ledger event')
    require(enrolled == known, 'setup did not acknowledge every planned cell')
    require(len(windows) == 2 and set(invoked) == set(completed), 'unfinished load window or invocation')
    expected = trace(scenario['seed'], scenario['name'], scenario['arrivals'], cells)
    require(offered == dict(enumerate(expected)), 'offered load differs from the frozen arrival trace')
    seconds = (windows[1]['monotonic_ns'] - windows[0]['monotonic_ns']) / 1e9
    require(seconds >= scenario['load_seconds'], 'measured load window is shorter than its allocation')
    return invoked, completed, seconds, unexpected


def replicas(rows, restored, label):
    """Return each cell's value and version when all restored voters agree."""
    observed = {}
    for row in array(rows, label + ' replica observations'):
        fields(row, 'cell node history value version', label + ' replica')
        require(type(row['node']) is int, f'invalid {label} replica node')
        observed.setdefault(row['cell'], []).append(row)
    values = {}
    for cell, history in restored.items():
        rows = observed.pop(cell, [])
        if sorted(row['node'] for row in rows) != sorted(history['voters']):
            continue
        if any(row['history'] != history['history'] for row in rows):
            continue
        states = {(count(row['value'], 'replica value'), count(row['version'], 'replica version')) for row in rows}
        require(all(version > 0 for _, version in states), 'replica version must be nonzero')
        if len(states) == 1:
            values[cell] = next(iter(states))
    require(not observed, f'{label} observations name an unplanned cell')
    return values


def restoration(record, sources, used, new):
    data = fields(record, 'histories replicas retained old_tokens callbacks peer_seed_bytes', 'restore')
    restored, fresh = {}, set()
    slots = {row['node'] for row in new.values()}
    for row in array(data['histories'], 'restored histories'):
        fields(row, 'history source cells voters', 'restored history')
        source = sources.get(row['source'])
        require(source is not None and row['cells'] == source['cells'], 'restored history has no fenced source')
        require(identity(row['history'], 'restored history') not in used | fresh, 'restore reused an old history')
        voters = array(row['voters'], 'restored voters')
        require(len(voters) == len(set(voters)) == 3 and set(voters) <= slots, 'restored history needs three new voters')
        fresh.add(row['history'])
        for cell in row['cells']:
            restored[cell] = row
    require({row['source'] for row in data['histories']} == set(sources) and len(fresh) == len(sources),
            'restore must cover every fenced source exactly once')
    for name in ('callbacks', 'peer_seed_bytes'):
        require(isinstance(data[name], dict) and set(data[name]) == set(new), f'{name} must cover every new voter')
        for value in data[name].values():
            count(value, name)
    tokens = {}
    for row in array(data['old_tokens'], 'old token probes'):
        fields(row, 'cell token accepted', 'old token probe')
        require(row['cell'] in restored and row['cell'] not in tokens and type(row['accepted']) is bool,
                'invalid old token probe')
        tokens[row['cell']] = row
    return restored, data, tokens


def counters(cell, operations, invoked, completed, restored, writers, first, final, managed):
    """Independent unit-counter oracle for one cell's ordered operations.

    Every write adds one, so each acknowledged result names a distinct commit.
    Acknowledged results bound the restored value from below; acknowledged and
    ambiguous attempts bound it from above. A strong read must observe every
    write acknowledged before it began and nothing no attempt could produce.
    """
    result = dict.fromkeys(('lost', 'duplicates', 'stale', 'double_writers', 'downgraded', 'invalid_versions'), 0)
    initial, terminal = first.get(cell), final.get(cell)
    restored_base = initial[0] if initial is not None else 0
    before, after, floor, token = [], [], [], None
    ambiguous = {'load': 0, 'restored': 0}
    attempts = {'load': [], 'restored': []}  # Invocation orders of writes that may have committed.
    replays = {}
    for row in operations:
        reply = completed[row['id']]
        if row['operation'] == 'write':
            ambiguous[row['phase']] += reply['outcome'] == 'ambiguous'
            if reply['outcome'] not in ('refused', 'rejected'):
                attempts[row['phase']].append(row['order'])
        if row['operation'] == 'replay':
            original = invoked.get(row['of'])
            require(original is not None and original['operation'] == 'write' and original['phase'] == 'load'
                    and original['cell'] == cell and original['identity'] == row['identity']
                    and completed[original['id']]['outcome'] == 'acknowledged',
                    'replay does not name an acknowledged load write')
            replays.setdefault(row['of'], [])
        if reply['outcome'] != 'acknowledged':
            continue  # Refused attempts may be retried under the same identity.
        allowed = writers[cell] if row['phase'] == 'load' else {restored[cell]['history']}
        result['double_writers'] += reply['history'] not in allowed
        if managed and row['operation'] != 'replay' and (row['phase'] == 'load' or initial is not None):
            # Enrollment starts at value zero, and archive import rebases the sequence to one.
            base = restored_base if row['phase'] == 'restored' else 0
            result['invalid_versions'] += reply['version'] != reply['value'] - base + 1
        if row['operation'] == 'write':
            result['downgraded'] += reply['durability'] != 's3'
            (before if row['phase'] == 'load' else after).append(reply['value'])
            floor.append((reply['monotonic_ns'], reply['value']))
            if row['phase'] == 'load':
                token = reply['token']
        elif row['operation'] == 'read':
            base = restored_base if row['phase'] == 'restored' else 0
            reached = max((value for clock, value in floor if clock < row['monotonic_ns']), default=base)
            ceiling = base + sum(order < reply['order'] for order in attempts[row['phase']])
            if row['phase'] == 'load' or cell in first:
                result['stale'] += reply['value'] < max(reached, base)
                result['duplicates'] += reply['value'] > ceiling
        else:
            replays[row['of']].append(reply['value'])
    for original, values in replays.items():
        if not values:
            result['lost'] += 1  # No attempt returned the restored receipt.
        result['duplicates'] += sum(value != completed[original]['value'] for value in values)
    result['duplicates'] += len(before) - len(set(before)) + len(after) - len(set(after))
    if initial is not None:
        result['invalid_versions'] += managed and initial[1] != 1
        result['lost'] += sum(value > restored_base for value in before)
        result['duplicates'] += max(0, restored_base - len(before) - ambiguous['load'])
        if terminal is not None:
            retained, version = terminal
            result['invalid_versions'] += managed and version != retained - restored_base + 1
            # Retained restart must keep the verified restored state as well.
            result['lost'] += max(0, restored_base - retained)
            result['lost'] += sum(value <= restored_base or value > retained for value in after)
            result['duplicates'] += max(0, retained - restored_base - len(after) - ambiguous['restored'])
        else:
            result['lost'] += sum(value <= restored_base for value in after)
    fresh = any(row['operation'] == 'write' and row['phase'] == 'restored'
                and completed[row['id']]['outcome'] == 'acknowledged' for row in operations)
    return result, token, bool(replays), fresh


def verify_scenario(directory, cohort, scenario, executable):
    """Campaign verification: only a Docker deployment's evidence qualifies."""
    return measure(directory, cohort, scenario, executable, PLATFORM)


def measure_development(directory, cohort, scenario, executable):
    """The same oracle over a development platform's run, marked development-only.

    The campaign never calls this; `verify_scenario` refuses such evidence.
    """
    platform = read_json(Path(directory) / 'evidence.json').get('platform')
    require(platform in DEVELOPMENT_PLATFORMS, 'not a development platform run')
    metrics = measure(directory, cohort, scenario, executable, platform)
    return {'development_only': True, 'platform': platform, 'metrics': metrics}


def measure(directory, cohort, scenario, executable, platform):
    directory = Path(directory)
    record = fields(read_json(directory / 'evidence.json'), EVIDENCE, 'scenario evidence')
    require(record['platform'] == platform,
            'scenario evidence comes from a development platform; it is never campaign evidence'
            if platform == PLATFORM else 'scenario evidence names another platform')
    require(record['format'] == 1 and record['scenario'] == scenario['name']
            and all(record[key] == scenario[key] for key in ('namespace', 'publication'))
            and record['image_mode'] == cohort['image_mode'], 'scenario evidence names another scenario or image mode')
    require(record['owner'] == scenario['owner'] and record['network'] == scenario['subnet'],
            'scenario evidence names another owned deployment')
    require(record['executable_sha256'] == executable, 'deployed executable differs from the verified image')
    sources, writers, old_histories = layout(cohort, scenario, record)
    archived = set()
    for row in array(record['archive'], 'archive boundary'):
        fields(row, 'history acknowledged_index archived_index reclaimed_index', 'archive boundary')
        require(row['history'] in sources and row['history'] not in archived, 'archive boundary outside fenced sources')
        acknowledged, covered, reclaimed = (count(row[key], key) for key in
                                            ('acknowledged_index', 'archived_index', 'reclaimed_index'))
        require(covered >= acknowledged, 'fenced before archive coverage reached the acknowledged ledger')
        require(not scenario['reclaimed'] or 1 <= reclaimed <= covered, 'stable scenario lacks reclaimed history')
        archived.add(row['history'])
    require(archived == set(sources), 'archive boundary must cover every fenced source')
    witness = authority(record['authority'], cohort)
    restored, data, tokens = restoration(record['restore'], sources, old_histories, witness['new'])
    invoked, completed, seconds, failed = ledger_history(read_ledger(directory / 'ledger.jsonl'),
                                                         cohort, scenario, witness['first_new'], platform)
    first = replicas(data['replicas'], restored, 'restored')
    final = replicas(data['retained'], restored, 'retained')
    totals = dict.fromkeys(('lost', 'duplicates', 'stale', 'double_writers', 'downgraded', 'invalid_versions'), 0)
    managed = scenario['namespace'] == 'managed'
    histories_written, by_cell = set(), {}
    for row in sorted(invoked.values(), key=lambda row: row['order']):
        by_cell.setdefault(row['cell'], []).append(row)
    for cell in restored:
        result, token, replayed, fresh = counters(cell, by_cell.get(cell, []), invoked, completed,
                                                  restored, writers, first, final, managed)
        for key, value in result.items():
            totals[key] += value
        if token is not None:
            probe = tokens.get(cell)
            require(probe is not None and probe['token'] == token, 'every acknowledged cell needs its old-token probe')
            require(replayed, 'every acknowledged cell needs a restored receipt replay')
        if fresh:
            histories_written.add(restored[cell]['history'])
    require(histories_written == {row['history'] for row in restored.values()},
            'every restored history needs an acknowledged fresh write')
    containers = {*witness['old'], *witness['new'], *witness['escaped']}
    require(isinstance(record['resources'], dict) and set(record['resources']) == containers,
            'memory peaks must cover every voter container')
    ratios = []
    for row in record['resources'].values():
        fields(row, 'memory_peak memory_max', 'memory observation')
        require(count(row['memory_max'], 'memory limit') > 0, 'memory limit must be positive')
        ratios.append(count(row['memory_peak'], 'memory peak') / row['memory_max'])
    unjoined, stopped = 0, set()
    for row in array(record['stops'], 'joined stops'):
        fields(row, 'container joined exit_code oom_killed', 'joined stop')
        require(row['container'] in witness['new'] and type(row['joined']) is bool
                and type(row['exit_code']) is int and type(row['oom_killed']) is bool, 'stop outside the new generation')
        stopped.add(row['container'])
        unjoined += not row['joined'] or row['exit_code'] != 0 or row['oom_killed']
    require(stopped == set(witness['new']), 'every new voter needs a joined stop')
    errors = array(record['errors'], 'recorded errors')
    require(all(isinstance(row, str) for row in errors), 'invalid recorded error')
    return {'lost_acknowledged_effects': totals['lost'], 'duplicate_mutations': totals['duplicates'],
            'stale_strong_reads': totals['stale'],
            'double_writers': witness['double_writers'] + totals['double_writers'],
            'unexpected_errors': failed + totals['downgraded'] + totals['invalid_versions'] + len(errors),
            'unjoined_owners': unjoined,
            'old_token_acceptances': sum(row['accepted'] for row in tokens.values()),
            'old_host_restart_acceptances': witness['old_host_restart_acceptances'],
            'peer_seed_bytes': sum(data['peer_seed_bytes'].values()),
            'restored_receipt_callbacks': sum(data['callbacks'].values()),
            'erased_voter_disks': witness['erased_voter_disks'], 'restored_cells': len(set(first) & set(final)),
            'peak_rss_limit_ratio': max(ratios), 'measured_seconds': seconds}


def cohort_metrics(rows):
    result = {name: sum(row[name] for row in rows) for name in SUMMED}
    result.update({name: min(row[name] for row in rows) for name in MINIMUM})
    result.update({name: max(row[name] for row in rows) for name in MAXIMUM})
    result['scenarios_completed'] = len(rows)
    result['measured_seconds'] = sum(row['measured_seconds'] for row in rows)
    return result


def verify(root):
    root = Path(root).resolve()
    receipt, record = read_json(root / 'receipt.json'), read_json(root / 'campaign.json')
    require(receipt['format'] == 1 and receipt['artifacts'] == campaign.artifacts(root),
            'missing or drifted evidence artifact')
    require(record['completed'] is True and record['profile'] == PROFILE, 'unfinished or different campaign')
    settings = record['settings']
    require(record['preflight']['source_manifest'] == campaign.source_manifest()
            == campaign.committed_manifest(settings['source_revision']),
            'checkout source drifted from frozen executable inputs')
    require(campaign.digest(settings['profiles_file']) == settings['profiles_sha256'], 'profile catalog drifted')
    profile = campaign.selected_profile(settings, PROFILE)
    require(profile == record['preflight']['profile'], 'selected profile drifted')
    planned = plan(settings, profile)
    require(record['preflight']['cohorts'] == planned and [row['plan'] for row in record['cohorts']] == planned
            and all(row['completed'] is True for row in record['cohorts']), 'cohort identity or completion differs')
    from cell_group_disaster_managed_docker import verify_launcher, verify_placement

    executable = record['preflight']['build']['binary_sha256']
    cohorts, placements = [], []
    for cohort in planned:
        directory = root / f"cohort-{cohort['ordinal']:03}"
        scenarios = {}
        for spec in cohort['scenarios']:
            scenario = directory / f"scenario-{spec['name']}"
            scenarios[spec['name']] = verify_scenario(scenario, cohort, spec, executable)
            if spec['namespace'] == 'managed':
                observed = read_json(scenario / 'evidence.json')
                capacities = verify_placement(scenario, settings, record['preflight'], spec,
                                              authority(observed['authority'], cohort), observed['resources'])
                fenced = [row['history'] for row in observed['archive']]
                if spec['publication'] == 'unpublished':
                    # The SDK fences declared children even when only the parent has an archive.
                    fenced.extend(row['history'] for row in observed['transition']['children'])
                verify_launcher(scenario, read_json(scenario / 'managed-docker.json'), fenced,
                                [row['history'] for row in observed['restore']['histories']])
                placements.append({'directory': scenario.relative_to(root).as_posix(), 'capacity': capacities})
        metrics = cohort_metrics(list(scenarios.values()))
        cohorts.append({**{key: cohort[key] for key in ('ordinal', 'repetition', 'image_mode', 'occupancy')},
                        'metrics': metrics, 'scenarios': scenarios,
                        'gates': campaign.numeric_gates(profile, metrics)})
    catalog = campaign.ROOT / 'docs/design/multi-raft/cell-groups/profiles.json'
    release = settings['profiles_sha256'] == campaign.digest(catalog)
    qualified = release and all(gate['status'] == 'passed' for row in cohorts for gate in row['gates'].values())
    return {'verified': True, 'profile': PROFILE, 'cohorts': cohorts, 'qualified': qualified,
            'managed_placements': placements, 'release_profile_catalog': release, 'scope': SCOPE}


def aggregate(profile, rows):
    """Retain the worst cohort for every bound, as plan.py requires."""
    result = {}
    for name, bounds in profile['checks'].items():
        (op, bound), = bounds.items()
        values = [row['metrics'][name] for row in rows]
        require(op != 'eq' or all(value == bound for value in values), f'cohort equality gate failed: {name}')
        result[name] = max(values) if op == 'max' else min(values) if op == 'min' else bound
    return result


def export(run, evidence, repository=campaign.ROOT):
    """Write a plan.py profile report for a verified, fully qualified run."""
    run, repository = Path(run).resolve(), Path(repository).resolve()
    evidence = Path(evidence).absolute()
    require(evidence.parent.resolve().is_relative_to(repository) and not evidence.exists(),
            'evidence must be a fresh directory inside the repository')
    result = verify(run)
    failed = sorted({name for row in result['cohorts'] for name, gate in row['gates'].items()
                     if gate['status'] != 'passed'})
    require(result['qualified'], 'run is retained but not qualified: ' + (', '.join(failed) or 'profile catalog'))
    record = read_json(run / 'campaign.json')
    settings, preflight = record['settings'], record['preflight']
    profile = preflight['profile']
    evidence.mkdir(mode=0o700, parents=True)

    def put(name, value):
        path = evidence / name
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if isinstance(value, Path):
            shutil.copyfile(value, path)
        else:
            path.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + '\n')
        return {'path': path.relative_to(repository).as_posix(), 'sha256': campaign.digest(path)}

    ledgers = []
    for cohort in preflight['cohorts']:
        for spec in cohort['scenarios']:
            source = run / f"cohort-{cohort['ordinal']:03}/scenario-{spec['name']}/ledger.jsonl"
            item = put(f"ledgers/cohort-{cohort['ordinal']:03}-{spec['name']}.jsonl", source)
            ledgers.append({'cohort': cohort['ordinal'], 'scenario': spec['name'], **item})
    ledger = put('ledger.json', {'format': 1, 'run_id': settings['run_id'], 'ledgers': ledgers})
    rows = []
    for cohort, verified in zip(preflight['cohorts'], result['cohorts']):
        rows.append({'variant': 'replacement', 'occupancy': cohort['occupancy'], 'image_mode': cohort['image_mode'],
                     'repetition': cohort['repetition'], 'source_revision': settings['source_revision'],
                     'executable_sha256': preflight['build']['binary_sha256'], 'ledger_sha256': ledger['sha256'],
                     'measured_seconds': verified['metrics']['measured_seconds'], 'cells': cohort['cells'],
                     'nodes': cohort['nodes'], 'voters': cohort['voters'],
                     'offered_requests_per_second': cohort['rate'],
                     'metrics': {name: verified['metrics'][name] for name in profile['checks']}})
    metrics = aggregate(profile, rows)
    measurements = put('measurements.json', {'metrics': metrics, 'cohorts': rows})
    deployments = []
    for placement in result['managed_placements']:
        directory = placement['directory']
        prefix = f'managed-topology/{directory}'
        evidence_files = ['managed-docker.json', 'managed-launcher.json', *placement['capacity']]
        deployments.append({'directory': directory, 'observations': [
            put(f'{prefix}/{name}', run / directory / name) for name in evidence_files]})
    topology = put('topology.json', {
        'kind': profile['topology'], 'engine_id_sha256': hashlib.sha256(settings['engine_id'].encode()).hexdigest(),
        'nodes': [{'id': f'node{n}'} for n in range(1, profile['nodes'] + 1)],
        'managed_deployments': deployments})
    schedule = put('fault-schedule.json', {'format': 1, 'profile_id': PROFILE, 'scenarios': list(SCENARIOS),
                                           'cohorts': preflight['cohorts']})
    verification = put('verification.json', {
        'format': 1, 'source_revision': settings['source_revision'], 'complete': True, 'qualified': True,
        'ledger_sha256': ledger['sha256'], 'measurements_sha256': measurements['sha256'],
        'topology_sha256': topology['sha256'], 'fault_schedule_sha256': schedule['sha256'],
        'verifier_sha256': campaign.digest(Path(__file__)), 'run_receipt_sha256': campaign.digest(run / 'receipt.json'),
        'scenarios': [{'cohort': row['ordinal'], 'scenario': name, 'metrics': values}
                      for row in result['cohorts'] for name, values in row['scenarios'].items()]})
    vm = preflight['vm']
    replacement_vm = preflight['replacement']['vm']
    environment = (f"{vm['os']} Docker source engine with {vm['cpus']} CPUs and {vm['memory']} bytes; "
                   f"replacement engine with {replacement_vm['cpus']} CPUs and {replacement_vm['memory']} bytes; "
                   f"RustFS {settings['rustfs_image']}; Cellar image {settings['image']}. {SCOPE}")
    report = {'format': 1, 'profile_id': PROFILE, 'source_revision': settings['source_revision'],
              'profiles_sha256': settings['profiles_sha256'],
              'executable_sha256': preflight['build']['binary_sha256'], 'environment': environment,
              'topology': profile['topology'], 'metrics': metrics,
              'artifacts': {'ledger': ledger, 'measurements': measurements, 'topology': topology,
                            'fault_schedule': schedule, 'verification': verification}}
    return put('profile-' + PROFILE + '.json', report)
