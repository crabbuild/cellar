# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import copy
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import unittest
import urllib.error
from unittest.mock import patch

from primitive_compare import attach_store_requests, DEFAULT_FAMILIES, Engine, FAMILIES, GIB, Limits, MAX_INITIAL_GROUPS, RAFT_ONLY_FAMILIES, parse_cgroup, population, require_family_modes, validate_rows, wait_store_ready, request, serving_leaders, sample_container, record_load_evidence, capture_raft_failure
from primitive_compare import case_data_mounts, summarize_write_metrics
from primitive_load import (MAX_PENDING_SAMPLES, MAX_RETAINED_PROBE_RETRIES, PENDING_HEARTBEAT_MS, PROBE_ATTEMPTS,
                            Client, ConvergenceError, Refused, Unconfirmed, alarm_batch, await_convergence,
                            convergence_round, history_violations, history_window, latency_summary, phases,
                            resolution, retain_pending, value_for, window, workflow_batch)


def rows(family='sql'):
    result = []
    for phase in (['warmup', 'enqueue'] if family == 'queue' else ['warmup', 'write', 'read']):
        samples = [1000, 4000]
        row = {'repeat':0,'family':family,'concurrency':1,'phase':phase,'requested_seconds':3,
               'elapsed_seconds':3,'verified':True,'errors':[],'attempts':2,'successful_requests':2,
               'attempt_latency_us':samples,'success_latency_us':samples,'attempt_latency':latency_summary(samples),
               'success_latency':latency_summary(samples),'requests_per_second':2/3,
               'refusals':0,'refusal_latency_us':[],'refusal_latency':latency_summary([]),'refused_writes':[]}
        if family == 'queue':
            batches={f'fixture.{phase}.0.{sequence}':
                     [{'id':f'fixture.{phase}.0.{sequence}.{item}',
                       'value':value_for(f'fixture.{phase}.0.{sequence}')} for item in range(8)]
                     for sequence in [1,2]}
            hashes={message['id']:hashlib.sha256(message['value'].encode()).hexdigest()
                    for messages in batches.values() for message in messages}
            metrics=[{'backlog':0,'dead':0} for _ in range(24)]
            row.update(acknowledged_messages=16,delivered_messages=16,missing_messages=[],extra_messages=[],
                       queue_metrics=metrics,enqueue_and_drain_seconds=4,duplicate_deliveries=0,
                       enqueue_messages_per_second=16/3,verified_messages_per_second_including_drain=4,
                       attempted_batches=batches,acknowledged_message_hashes=hashes,
                       delivery_probe_round=1,delivery_probe_complete=True,delivery_set_verified=True,
                       delivery_observations={str(node):{'round':1,'messages':
                           {key:[value,1] for key,value in hashes.items()} if node==0 else {}}
                                              for node in range(3)},
                       queue_metrics_probe_round=1,queue_metrics_probe_complete=True,
                       queue_settlement_verified=True,
                       queue_metric_observations={str(entity):{'round':1,'metrics':metric}
                                                  for entity,metric in enumerate(metrics)})
        elif phase != 'read':
            row['prefix'] = f'fixture.{phase}'
            acknowledged = [{'entity': sequence - 1, 'key': row['prefix'] + '.0',
                             'identity': f"{row['prefix']}.0.{sequence}",
                             'value_sha256': hashlib.sha256(value_for(f"{row['prefix']}.0.{sequence}").encode()).hexdigest()}
                            for sequence in [1, 2]]
            row.update(producer_workers=[{'worker': 0, 'attempts': 2, 'acknowledged': 2, 'refused': 0}],
                       acknowledged_writes=acknowledged, unconfirmed_writes=[], verified_keys=2,
                       readback_probe_pending=None, readback_probe_complete=True,
                       readback_observations=[{'entity': item['entity'], 'key': item['key'],
                           'expected_identity': item['identity'], 'expected_sha256': item['value_sha256'],
                           'observed_type': 'str', 'observed_sha256': item['value_sha256'],
                           'matching_unconfirmed_identities': [],
                           'matching_refused_identities': []} for item in acknowledged])
        result.append(row)
    if family in ('sql', 'kv'):
        result.append(history_row(family))
    return result


def history_row(family='sql', prefix='fixture.history'):
    """A qualified C1 history: write the register, then read it back."""
    operations = [{'op': 'write', 'worker': 0, 'entity': 0, 'key': prefix + '.0', 'identity': prefix + '.0.1',
                   'outcome': 'ok', 'start_ns': 0, 'end_ns': 10},
                  {'op': 'read', 'worker': 0, 'entity': 0, 'key': prefix + '.0', 'start_ns': 20, 'end_ns': 30,
                   'observed_sha256': hashlib.sha256(value_for(prefix + '.0.1').encode()).hexdigest()}]
    samples = [1000, 4000]
    return {'repeat': 0, 'family': family, 'concurrency': 1, 'phase': 'history', 'prefix': prefix,
            'requested_seconds': 3, 'elapsed_seconds': 3, 'verified': True, 'errors': [], 'attempts': 2,
            'successful_requests': 2, 'success_latency_us': samples, 'success_latency': latency_summary(samples),
            'requests_per_second': 2 / 3, 'refusals': 0, 'refusal_latency_us': [], 'refusal_latency': latency_summary([]),
            'refused_writes': [], 'operations': operations, 'convergence': None, 'ambiguity_resolution': [],
            'history_violations': [], 'history_violation_count': 0, 'history_verified': True}


def layout(family='sql', entities=None, cells=None, cells_per_group=None):
    return population(family, SimpleNamespace(entities=24 if entities is None and cells is None else entities,
                                              cells=cells, cells_per_group=cells_per_group))


def topology(family='sql', leaders=(1,2,3), shape=None):
    shape = shape or layout(family)
    profile = {'family':family,'entities':shape['entities'],'logicalCells':shape['cells'],'groups':shape['groups'],
               'votersPerGroup':3,'cellsPerGroup':shape['cells_per_group'],
               'layout':{'groups':[{'cells':cells} for cells in shape['group_cells']]}}
    count = shape['groups']
    return [{'node':node,'profile':copy.deepcopy(profile),
             'groups':[{'cells':cells,'leader':leader,'term':2,'ready':node==leader}
                       for cells, leader in zip(shape['group_cells'], leaders)],
             'resources':{'physical_counts':{'durable_groups':count,'attached_groups':count,'unattached_groups':0,'dormant_groups':0,'pending_groups':0}}}
            for node in range(1,4)]


class ComparisonEvidenceTests(unittest.TestCase):
    def test_data_mounts_require_distinct_block_devices(self):
        mounts = [f'/disks/{slot}/run' for slot in range(4)]
        engine = Engine('test', {})
        def mountinfo(*args):
            source = args[args.index('--mount') + 1]
            slot = mounts.index(source.split('source=')[1].split(',')[0])
            return ('1 0 0:1 / / rw - overlay overlay rw\n'
                    f'2 1 7:{slot} /run /data rw - ext4 /dev/loop{slot} rw')
        with patch.object(engine, 'call', side_effect=mountinfo):
            _, devices = case_data_mounts(SimpleNamespace(image='test', data_mounts=mounts),
                                          engine, 'test', 'test')
        self.assertEqual(devices['rustfs']['device'], '7:3')
        shared = mountinfo('--mount', 'type=bind,source=/disks/0/run,destination=/data')
        with (patch.object(engine, 'call', return_value=shared),
              self.assertRaisesRegex(ValueError, 'distinct block devices')):
            case_data_mounts(SimpleNamespace(image='test', data_mounts=mounts), engine, 'test', 'test')

    def test_write_metrics_use_each_voters_delta_and_window_acknowledgements(self):
        from test_raft_metrics import completed, rows as samples
        before, after = samples(1), samples(2)
        for node, (start, end) in enumerate(zip(before, after)):
            start['retained_entries'] = [10, 11]
            end['retained_entries'] = [12 + node, 13]
            completed(end['sample']['performance'], 51)
        write = rows('kv')[1]
        write['write_metrics'] = {'before': before, 'after': after}
        summary = summarize_write_metrics(write, 2)
        self.assertEqual(summary['acknowledgement_p99_ms'], 4)
        self.assertEqual(summary['voters'][3]['retained_entries_after'], [14, 13])
        self.assertEqual(summary['voters'][3]['engine_file_syncs_per_ack'], 0.5)
        self.assertEqual(summary['voters'][3]['settlement']['count'], 0)
        with self.assertRaisesRegex(ValueError, 'retained group entries'):
            summarize_write_metrics(write, 1)

    def test_population_derives_rf3_groups_from_explicit_width(self):
        self.assertEqual(layout('sql'), {'entities':24,'cells':24,'cells_per_group':8,'groups':3,'group_cells':[8,8,8]})
        self.assertEqual(layout('queue')['cells'], 48)
        wide = layout('sql', cells=1024, cells_per_group=256)
        self.assertEqual((wide['entities'], wide['groups'], wide['group_cells']), (1024, 4, [256]*4))
        narrow = layout('kv', cells=1024, cells_per_group=64)
        self.assertEqual((narrow['groups'], sum(narrow['group_cells'])), (16, 1024))
        queue = layout('queue', cells=1024, cells_per_group=128)
        self.assertEqual((queue['entities'], queue['cells'], queue['groups']), (512, 1024, 8))
        partial = layout('sql', cells=300, cells_per_group=128)
        self.assertEqual(partial['group_cells'], [128, 128, 44])
        # Initial routes page up to the directory's own max_groups ceiling, so
        # every layout the runner can express initializes, up to one group per cell.
        self.assertEqual(MAX_INITIAL_GROUPS, 1_000_000)
        self.assertEqual(layout('sql', cells=1024, cells_per_group=8)['groups'], 128)
        self.assertEqual(layout('sql', cells=1024, cells_per_group=7)['groups'], 147)
        self.assertEqual(layout('sql', cells=1024, cells_per_group=4)['group_cells'], [4]*256)
        self.assertEqual(layout('queue', cells=1024, cells_per_group=1)['groups'], 1024)
        with patch('primitive_compare.MAX_INITIAL_GROUPS', 255):
            self.assertEqual(layout('sql', cells=1020, cells_per_group=4)['groups'], 255)
            with self.assertRaises(ValueError):
                layout('sql', cells=1024, cells_per_group=4)
        for invalid in [dict(cells=1025), dict(cells=1024, cells_per_group=257), dict(cells=0),
                        dict(cells=1024, cells_per_group=0)]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                layout('sql', **invalid)
        with self.assertRaises(ValueError):
            layout('queue', cells=1023, cells_per_group=64)

    def test_wide_population_balances_leaders_round_robin(self):
        shape = layout('sql', cells=1024, cells_per_group=256)
        self.assertEqual(serving_leaders(topology('sql', (1,2,3,1), shape), 'sql', shape), [1,2,3,1])
        states = topology('sql', (1,2,3,1), shape)
        states[2]['groups'][3]['cells'] = 255
        with self.assertRaises(ValueError):
            serving_leaders(states, 'sql', shape)
        with self.assertRaises(ValueError):
            serving_leaders(topology('sql', (1,2,3,1), shape), 'sql', layout('sql', cells=1024, cells_per_group=128))

    def test_read_proof_refusal_retains_ingress_and_clock_evidence(self):
        clock = [100.0]

        class RefusingClient:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, _):
                if node != 1 or operation != 'read':
                    raise AssertionError('unexpected request')
                clock[0] = 100.003
                raise ValueError('HTTP 503: cell dispatch: Version(Expired)')

        with (patch('primitive_load.Client', RefusingClient),
              patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]),
              patch('primitive_load.time.monotonic_ns', side_effect=[100_001_000_000, 100_003_000_000]),
              patch('primitive_load.time.time_ns', return_value=1_700_000_000_104_000_000)):
            row = window(['a', 'b', 'c'], 'secret', 'kv', 24, 'clock', 'read', 1, 1)
        self.assertFalse(row['verified'])
        self.assertEqual(row['attempts'], 1)
        self.assertEqual(row['attempt_latency_us'], [2000])
        self.assertEqual(row['errors'], [{
            'worker': 0, 'sequence': 1, 'entity': 0, 'identity': 'clock.0.1',
            'ingress_node': 2, 'finished_unix_ms': 1_700_000_000_104,
            'finished_window_us': 3000,
            'error': 'HTTP 503: cell dispatch: Version(Expired)',
            'mutation_outcome': 'read_failed',
        }])

    def setUp(self):
        self.args = SimpleNamespace(repetitions=1, concurrency=[1], warmup=3, seconds=3)

    def test_failed_node_observation_keeps_other_owners_and_missing_node_explicit(self):
        states=topology()
        with patch('primitive_compare.request',side_effect=[states[0],ValueError('owner closed'),states[2]]) as observe:
            evidence=capture_raft_failure(['http://node1','http://node2','http://node3'],'test-token')
        self.assertEqual(evidence['observations'],[states[0],states[2]])
        self.assertEqual(evidence['errors'],[{'node':2,'error':'owner closed'}])
        self.assertEqual(observe.call_count,3)
        self.assertEqual([call.args[0] for call in observe.call_args_list],['http://node1/state','http://node2/state','http://node3/state'])
        with self.assertRaises(ValueError):
            serving_leaders(evidence['observations'],'sql', layout('sql'))

    def test_incomplete_or_manipulated_windows_cannot_qualify(self):
        validate_rows(rows(), 'sql', self.args, 24)
        for mutation in ['missing','failed','errors','latency','rate','duration']:
            value = copy.deepcopy(rows())
            if mutation == 'missing':
                value.pop()
            elif mutation == 'failed':
                value[1]['verified'] = False
            elif mutation == 'errors':
                value[1]['errors'] = [{'mutation_outcome':'unconfirmed'}]
            elif mutation == 'latency':
                value[1]['success_latency']['p99_ms'] = 0
            elif mutation == 'rate':
                value[1]['requests_per_second'] = 99
            else:
                value[1]['elapsed_seconds'] = 1
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                validate_rows(value, 'sql', self.args, 24)

    def test_queue_ack_delivery_and_drain_all_required(self):
        validate_rows(rows('queue'), 'queue', self.args, 24)
        duplicated=rows('queue')
        duplicated[1]['delivery_observations']['1']['messages']=copy.deepcopy(
            duplicated[1]['delivery_observations']['0']['messages'])
        duplicated[1]['duplicate_deliveries']=16
        validate_rows(duplicated,'queue',self.args, 24)
        for field, replacement in [('delivered_messages',15),('acknowledged_messages',15),
                                   ('extra_messages',['unknown']),('queue_metrics',[{'backlog':1,'dead':0}]),
                                   ('enqueue_messages_per_second',99),('verified_messages_per_second_including_drain',99),
                                   ('enqueue_and_drain_seconds',1)]:
            value=copy.deepcopy(rows('queue'))
            value[1][field]=replacement
            with self.subTest(field=field), self.assertRaises(ValueError):
                validate_rows(value,'queue',self.args, 24)

    def test_queue_api_float_counts_require_complete_zero_settlement(self):
        # QueueMetrics exposes f64 counts, so real JSON replies contain 0.0.
        value = rows('queue')
        for row in value:
            for metric in row['queue_metrics']:
                metric.update(backlog=0.0, dead=0.0)
        validate_rows(value, 'queue', self.args, 24)
        for field in ['backlog', 'dead']:
            for count in [True, False, '0', None, -1, -1.0, 0.5,
                          float('nan'), float('inf'), float('-inf'), 1, 1.0]:
                invalid = copy.deepcopy(value)
                invalid[1]['queue_metrics'][0][field] = count
                # Keep the observer in agreement: invalid or unsettled counts
                # must fail independently of the existing observer proof.
                invalid[1]['queue_metric_observations']['0']['metrics'][field] = count
                with self.subTest(field=field, count=count), self.assertRaises(ValueError):
                    validate_rows(invalid, 'queue', self.args, 24)

    def test_queue_ledger_mismatch_or_partial_probe_cannot_qualify(self):
        for mutation in ['missing-ledger','hash','body','duplicate-id','delivery-round',
                         'missing-node','delivery-count','duplicate-count','metrics-round',
                         'missing-metric','delivery-incomplete','settlement-unverified']:
            value=copy.deepcopy(rows('queue'))
            row=value[1]
            first=next(iter(row['acknowledged_message_hashes']))
            batch=next(iter(row['attempted_batches']))
            if mutation=='missing-ledger':row.pop('acknowledged_message_hashes')
            elif mutation=='hash':row['acknowledged_message_hashes'][first]='00'*32
            elif mutation=='body':row['attempted_batches'][batch][0]['value']='changed'
            elif mutation=='duplicate-id':row['attempted_batches'][batch][1]['id']=first
            elif mutation=='delivery-round':row['delivery_observations']['0']['round']=0
            elif mutation=='missing-node':row['delivery_observations'].pop('2')
            elif mutation=='delivery-count':row['delivery_observations']['0']['messages'][first][1]=True
            elif mutation=='duplicate-count':row['delivery_observations']['0']['messages'][first][1]=2
            elif mutation=='metrics-round':row['queue_metric_observations']['0']['round']=0
            elif mutation=='missing-metric':row['queue_metric_observations'].pop('23')
            elif mutation=='delivery-incomplete':row['delivery_probe_complete']=False
            else:row['queue_settlement_verified']=False
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):
                validate_rows(value,'queue',self.args, 24)

    def test_sql_kv_write_ledgers_cannot_be_missing_or_manipulated(self):
        for family in ['sql', 'kv']:
            validate_rows(rows(family), family, self.args, 24)
            for mutation in ['missing', 'worker-count', 'worker-bool', 'ack-identity', 'ack-entity',
                             'ack-hash', 'duplicate-key', 'missing-readback', 'observed-hash',
                             'observed-type', 'pending-probe', 'incomplete-probe', 'unconfirmed-write']:
                value = rows(family)
                row = value[1]
                if mutation == 'missing': row.pop('acknowledged_writes')
                elif mutation == 'worker-count': row['producer_workers'][0]['acknowledged'] = 1
                elif mutation == 'worker-bool': row['producer_workers'][0]['worker'] = False
                elif mutation == 'ack-identity': row['acknowledged_writes'][0]['identity'] = 'foreign'
                elif mutation == 'ack-entity': row['acknowledged_writes'][0]['entity'] = 12
                elif mutation == 'ack-hash': row['acknowledged_writes'][0]['value_sha256'] = '00' * 32
                elif mutation == 'duplicate-key': row['acknowledged_writes'][1] = copy.deepcopy(row['acknowledged_writes'][0])
                elif mutation == 'missing-readback': row['readback_observations'].pop()
                elif mutation == 'observed-hash': row['readback_observations'][0]['observed_sha256'] = '00' * 32
                elif mutation == 'observed-type': row['readback_observations'][0]['observed_type'] = 'bytes'
                elif mutation == 'pending-probe': row['readback_probe_pending'] = {'entity': 0}
                elif mutation == 'incomplete-probe': row['readback_probe_complete'] = False
                else: row['unconfirmed_writes'] = [copy.deepcopy(row['acknowledged_writes'][0])]
                with self.subTest(family=family, mutation=mutation), self.assertRaises(ValueError):
                    validate_rows(value, family, self.args, 24)

    def test_kernel_limits_are_checked_against_requested_profile(self):
        source=f'cpu.max\n100000 100000\nmemory.max\n{2*GIB}\nmemory.swap.max\n0\ncpu.stat\nusage_usec 12\nmemory.current\n1024\nmemory.peak\n2048\nmemory.events\noom 0\noom_kill 0\nmemory.stat\nanon 512\n'
        self.assertEqual(parse_cgroup(source)['cpu.stat']['usage_usec'],12)
        pressure = source + ('cpu.pressure\nsome avg10=1.50 avg60=0.25 avg300=0.00 total=4321\n'
                             'full avg10=0.00 avg60=0.00 avg300=0.00 total=7\n'
                             'io.pressure\nsome avg10=0.00 avg60=0.00 avg300=0.00 total=99\n'
                             'io.stat\n254:0 rbytes=10 wbytes=20 rios=1 wios=2 dbytes=0 dios=0\n')
        parsed = parse_cgroup(pressure)
        self.assertEqual(parsed['cpu.pressure']['some'], {'avg10': 1.5, 'avg60': 0.25, 'avg300': 0.0, 'total': 4321})
        self.assertEqual(parsed['cpu.pressure']['full']['total'], 7)
        self.assertEqual(parsed['io.pressure']['some']['total'], 99)
        self.assertEqual(parsed['io.stat']['254:0']['wbytes'], 20)
        # A kernel without the optional files still yields a complete sample.
        self.assertNotIn('io.pressure', parse_cgroup(source))
        for bad in [source.replace('100000 100000','200000 100000'),source.replace('100000 100000','max 100000'),
                    source.replace(str(2*GIB),str(3*GIB)),source.replace('memory.swap.max\n0','memory.swap.max\n1')]:
            with self.assertRaises(ValueError):
                parse_cgroup(bad)
        larger = source.replace('100000 100000', '200000 100000').replace(str(2*GIB), str(4*GIB))
        self.assertEqual(parse_cgroup(larger, 2, 4*GIB)['memory.peak'], '2048')
        for bad in [source, larger.replace('200000 100000', '100000 100000'), larger.replace(str(4*GIB), str(2*GIB))]:
            with self.assertRaises(ValueError):
                parse_cgroup(bad, 2, 4*GIB)

    def test_store_request_counts_follow_each_window_and_refuse_drops(self):
        capture = ('1000.000100 eth0  In  IP 10.0.0.2.1 > 10.0.0.3.9000: Flags [P.], length 85\n'
                   '..GET /b/cell-group-archives/g/entries/1 HTTP/1.1\n'
                   '1002.500000 eth0  In  IP 10.0.0.2.1 > 10.0.0.3.9000: Flags [P.], length 85\n'
                   '..PUT /b/nodes/raft-node1.json HTTP/1.1\n')
        rows = [{'phase': 'write', 'concurrency': 4, 'repeat': 0, 'successful_requests': 500,
                 'started_unix_ms': 999_000, 'finished_unix_ms': 1_001_000},
                {'phase': 'read', 'concurrency': 4, 'repeat': 0, 'successful_requests': 0,
                 'started_unix_ms': 1_001_000, 'finished_unix_ms': 1_003_000}]
        for dropped, ok in [(0, True), (2, False)]:
            calls = []
            class Fake:
                def call(self, *args):
                    calls.append(args[0])
                    return capture + f'{dropped} packets dropped by kernel' if args[0] == 'logs' else ''
            record = {'store_request_counter': 'counter'}
            with tempfile.TemporaryDirectory() as directory, self.subTest(dropped=dropped):
                if not ok:
                    with self.assertRaisesRegex(ValueError, 'dropped packets'):
                        attach_store_requests(Fake(), record, rows, Path(directory))
                    continue
                attach_store_requests(Fake(), record, rows, Path(directory))
                self.assertEqual(calls, ['kill', 'wait', 'logs', 'rm'])
                counts = record['store_requests']
                self.assertEqual((counts['requests'], counts['dropped']), (2, 0))
                self.assertEqual([w['requests'] for w in counts['windows']], [1, 1])
                self.assertEqual(counts['windows'][0]['requests_per_1000_operations'], 2)
                self.assertEqual(counts['windows'][0]['by_method_family'], {'GET archive': 1})
                self.assertIsNone(counts['windows'][1]['requests_per_1000_operations'])
                self.assertEqual((Path(directory) / 'store-requests.tsv').read_text().splitlines(),
                                 ['1000000\tGET\tarchive', '1002500\tPUT\tleases'])

    def test_node_limits_assign_disjoint_cpu_sets(self):
        self.assertEqual([Limits().cpuset(slot) for slot in range(5)], ['0', '1', '2', '3', '4'])
        self.assertEqual(Limits().arguments(0)[:8], ['--cpus', '1', '--cpuset-cpus', '0', '--memory', '2048m', '--memory-swap', '2048m'])
        limits = Limits(2, 4)
        self.assertEqual([limits.cpuset(slot) for slot in range(5)], ['0,1', '2,3', '4,5', '6', '7'])
        self.assertEqual(limits.arguments(2)[:8], ['--cpus', '2', '--cpuset-cpus', '4,5', '--memory', '4096m', '--memory-swap', '4096m'])
        self.assertEqual(limits.arguments(3)[:8], ['--cpus', '1', '--cpuset-cpus', '6', '--memory', '4096m', '--memory-swap', '4096m'])
        self.assertEqual(limits.arguments(4)[:8], ['--cpus', '1', '--cpuset-cpus', '7', '--memory', '2048m', '--memory-swap', '2048m'])
        self.assertEqual(limits.arguments(5)[:6], ['--cpus', '1', '--cpuset-cpus', '8', '--memory', '256m'])
        self.assertEqual(Limits(1, 2, 8).arguments(3)[4:6], ['--memory', '8192m'])
        for cpus, memory in [(0, 2), (3, 2), (1, 1), (1, 5)]:
            with self.subTest(cpus=cpus, memory=memory), self.assertRaises(ValueError):
                Limits(cpus, memory)
        for store in (1, 9):
            with self.subTest(store=store), self.assertRaises(ValueError):
                Limits(1, 2, store)

    def test_wrong_container_owner_image_or_limits_refuse(self):
        state={'id':'exact','owner':'mine','cpus':10**9,'memory':2*GIB,'swap':2*GIB,'cpuset':'1','image':'sha256:one'}
        engine=Engine('unused',{})
        engine.inspect=lambda _: state
        engine.owned('exact','mine',1,'sha256:one')
        for field,replacement in [('id','other'),('owner','foreign'),('cpus',0),('memory',0),('swap',3*GIB),('cpuset','0'),('image','sha256:other')]:
            old=state[field]
            state[field]=replacement
            with self.subTest(field=field),self.assertRaises(ValueError):
                engine.owned('exact','mine',1,'sha256:one')
            state[field]=old
        larger=Engine('unused',{},Limits(2,4))
        node={'id':'exact','owner':'mine','cpus':2*10**9,'memory':4*GIB,'swap':4*GIB,'cpuset':'2,3','image':'sha256:one'}
        larger.inspect=lambda _: node
        larger.owned('exact','mine',1,'sha256:one')
        with self.assertRaises(ValueError):
            engine.inspect=lambda _: node
            engine.owned('exact','mine',1,'sha256:one')

    def test_healthy_followers_are_enrolled_but_only_leaders_are_ready(self):
        for family in ['sql','kv','queue']:
            self.assertEqual(serving_leaders(topology(family),family, layout(family)),[1,2,3])
            self.assertEqual(serving_leaders(topology(family,(1,1,2)),family, layout(family)),[1,1,2])

    def test_archive_interval_must_match_on_every_voter(self):
        family = 'workflow'
        shape = layout(family)
        states = topology(family)
        for state in states:
            state['profile']['archiveBackgroundIntervalMs'] = 30_000
        self.assertEqual(serving_leaders(states, family, shape, 30_000), [1, 2, 3])

        for wrong_interval in (2_000, None, '30000'):
            with self.subTest(wrong_interval=wrong_interval):
                differing = copy.deepcopy(states)
                differing[1]['profile']['archiveBackgroundIntervalMs'] = wrong_interval
                with self.assertRaisesRegex(ValueError, 'requested archive background interval'):
                    serving_leaders(differing, family, shape, 30_000)

        with self.assertRaisesRegex(ValueError, 'requested archive background interval'):
            serving_leaders(states, family, shape, 2_000)

    def test_sampler_accepts_only_successful_owned_load_exit_race(self):
        initial={'id':'load','owner':'mine','cpus':10**9,'memory':2*GIB,'swap':2*GIB,
                 'cpuset':'4','image':'sha256:one','restarts':0,
                 'state':{'Running':True,'ExitCode':0,'OOMKilled':False}}
        final=copy.deepcopy(initial)
        final['state']['Running']=False
        engine=Engine('unused',{})
        with patch.object(engine,'inspect',side_effect=[initial,final]), patch.object(engine,'call',side_effect=ValueError('exec failed')):
            cgroup, terminal=sample_container(engine,'load','mine',4,'sha256:one','load')
        self.assertIsNone(cgroup)
        self.assertEqual(terminal,final)
        for mutation in ['running','exit','oom','restart','owner','image','limits','node']:
            stopped=copy.deepcopy(final)
            load='load'
            if mutation=='running':stopped['state']['Running']=True
            elif mutation=='exit':stopped['state']['ExitCode']=1
            elif mutation=='oom':stopped['state']['OOMKilled']=True
            elif mutation=='restart':stopped['restarts']=1
            elif mutation=='owner':stopped['owner']='foreign'
            elif mutation=='image':stopped['image']='sha256:other'
            elif mutation=='limits':stopped['memory']=3*GIB
            else:load='other-load'
            with self.subTest(mutation=mutation), patch.object(engine,'inspect',side_effect=[initial,stopped]), patch.object(engine,'call',side_effect=ValueError('exec failed')):
                with self.assertRaises(ValueError):
                    sample_container(engine,'load','mine',4,'sha256:one',load)

    def test_failed_controller_recovers_emitted_windows_without_promoting_case(self):
        with tempfile.TemporaryDirectory() as directory:
            folder=Path(directory)
            observed=rows()
            (folder/'load.log').write_text('\n'.join('PRIMITIVE_COMPARE '+json.dumps(row) for row in observed)+'\n')
            record={'status':'FAILED','error':'load exited during sampling'}
            self.assertEqual(record_load_evidence(folder,record),observed)
            self.assertEqual(json.loads((folder/'windows.json').read_text()),observed)
            self.assertEqual(record['status'],'FAILED')
            self.assertEqual(record['error'],'load exited during sampling')
            self.assertEqual(len(record['windows']),4)
            self.assertNotIn('attempt_latency_us',record['windows'][0])
            self.assertNotIn('refusal_latency_us',record['windows'][0])
            # A history's raw operations stay in the window index, not the run record.
            self.assertNotIn('operations',record['windows'][3])
            self.assertEqual(record_load_evidence(folder,record),observed)
            (folder/'windows.json').write_text('[]\n')
            with self.assertRaisesRegex(ValueError,'differs from retained load log'):
                record_load_evidence(folder,record)
            self.assertEqual((folder/'windows.json').read_text(),'[]\n')
            self.assertEqual(record['status'],'FAILED')

    def test_failed_queue_window_reconciles_only_current_probe_observations(self):
        identity = 'queue.c16.15'
        body = 'batch payload'
        digest = hashlib.sha256(body.encode()).hexdigest()
        row = {
            'family': 'queue',
            'verified': False,
            'errors': [{'identity': identity, 'entity': 7, 'mutation_outcome': 'unconfirmed'}],
            'attempted_batches': {identity: [
                {'id': f'{identity}.{index}', 'value': body} for index in range(3)
            ]},
            'acknowledged_message_hashes': {'acknowledged': digest},
            'delivery_probe_round': 2,
            'delivery_probe_complete': False,
            'delivery_observations': {
                '0': {'round': 2, 'messages': {f'{identity}.0': [digest, 2]}},
                '1': {'round': 1, 'messages': {f'{identity}.1': [digest, 1],
                                              'acknowledged': [digest, 1]}},
                '2': {'round': 2, 'messages': {f'{identity}.2': ['other', 1]}},
            },
            'queue_metrics_probe_round': 3,
            'queue_metrics_probe_complete': False,
            'queue_metric_observations': {'7': {'round': 2, 'metrics': {'backlog': 0}}},
        }
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            (folder/'load.log').write_text('PRIMITIVE_COMPARE ' + json.dumps(row) + '\n')
            record = {'status': 'FAILED'}
            self.assertEqual(record_load_evidence(folder, record), [row])
            self.assertEqual(record['status'], 'FAILED')
            self.assertEqual(record['windows'][0]['queue_failure_evidence'], {
                'observed_nodes': [1, 3],
                'delivery_probe_complete': False,
                'queue_metrics_probe_complete': False,
                'acknowledged_messages_without_matching_observation': ['acknowledged'],
                'unconfirmed_batches': [{
                    'identity': identity, 'entity': 7, 'expected_messages': 3,
                    'delivery_observations': [
                        {'identity': f'{identity}.0', 'node': 1, 'body_matches': True, 'count': 2},
                        {'identity': f'{identity}.2', 'node': 3, 'body_matches': False, 'count': 1},
                    ],
                    'queue_metrics': None,
                }],
            })

    def test_unready_leader_missing_replica_or_divergent_inventory_refuses(self):
        for mutation in ['leader_not_ready','follower_claims_ready','missing_node','missing_group','wrong_cells','leader_disagrees','term_disagrees','wrong_node','missing_inventory','pending_group','profile_mismatch']:
            states=topology()
            if mutation=='leader_not_ready':states[0]['groups'][0]['ready']=False
            elif mutation=='follower_claims_ready':states[1]['groups'][0]['ready']=True
            elif mutation=='missing_node':states.pop()
            elif mutation=='missing_group':states[1]['groups'].pop()
            elif mutation=='wrong_cells':states[1]['groups'][0]['cells']=7
            elif mutation=='leader_disagrees':states[1]['groups'][0]['leader']=2
            elif mutation=='term_disagrees':states[1]['groups'][0]['term']=3
            elif mutation=='wrong_node':states[1]['node']=1
            elif mutation=='missing_inventory':states[1]['resources']['physical_counts'].pop('durable_groups')
            elif mutation=='pending_group':states[1]['resources']['physical_counts']['pending_groups']=1
            else:states[1]['profile']['logicalCells']=23
            with self.subTest(mutation=mutation),self.assertRaises(ValueError):
                serving_leaders(states,'sql', layout('sql'))

    def test_admin_refusal_keeps_the_typed_failure_without_retry(self):
        failure=urllib.error.HTTPError('http://owned/state',503,'unavailable',{},io.BytesIO(b'{"error":"UnsupportedCapability"}'))
        with patch('primitive_compare.urllib.request.urlopen',side_effect=failure) as call:
            with self.assertRaisesRegex(ValueError,'UnsupportedCapability'):
                request('http://owned/state','test-token')
        self.assertEqual(call.call_count,1)

    def test_store_readiness_does_not_accept_liveness_or_retry_mutations(self):
        class Ready:
            status=200
            def __enter__(self):return self
            def __exit__(self,*_):pass
        unavailable=urllib.error.HTTPError('http://store/health/ready',503,'not ready',{},None)
        with patch('store_probe.urllib.request.urlopen',side_effect=[unavailable,Ready()]) as request, patch('store_probe.time.sleep'):
            wait_store_ready('http://store')
        self.assertEqual(request.call_count,2)
        self.assertTrue(all(call.args[0]=='http://store/health/ready' for call in request.call_args_list))
        with patch('store_probe.urllib.request.urlopen',side_effect=unavailable), patch('store_probe.time.monotonic',side_effect=[0,61]):
            with self.assertRaisesRegex(RuntimeError,'readiness failed'):
                wait_store_ready('http://store')

    def test_unknown_mutation_stops_worker_without_fresh_identity_retry(self):
        calls=[]
        class FailingClient:
            def __init__(self,*_):pass
            def close(self):pass
            def request(self,node,operation,body):
                calls.append((node,operation,body))
                raise TimeoutError('response lost after possible commit')
        with patch('primitive_load.Client',FailingClient):
            result=window(['a','b','c'],'secret','kv', 24,'case','write',1,1)
        self.assertFalse(result['verified'])
        self.assertEqual(len(calls),1)
        self.assertEqual(result['attempts'],1)
        self.assertEqual(result['successful_requests'],0)
        self.assertEqual(result['errors'][0]['mutation_outcome'],'unconfirmed')
        self.assertEqual(result['errors'][0]['sequence'],1)
        self.assertEqual(len(value_for('any identity')),256)

    def test_sql_kv_failures_keep_producer_and_readback_evidence(self):
        for family in ['sql', 'kv']:
            for failure in ['overwrite', 'constructor', 'partial']:
                with self.subTest(family=family, failure=failure):
                    clock, database, instances, writes, reads = [100.0], {}, [], [], []
                    class FailingClient:
                        def __init__(self, *_):
                            instances.append(self)
                            if failure == 'constructor' and len(instances) == 2:
                                raise ValueError('verifier unavailable')
                        def close(self): pass
                        def request(self, node, operation, body):
                            if operation == 'write':
                                writes.append(dict(body))
                                database[body['entity'], body['key']] = body['value']
                                clock[0] += .01 if failure == 'overwrite' else 2 if failure == 'constructor' else .6
                                if failure == 'overwrite' and len(writes) == 25:
                                    raise TimeoutError('response lost after possible commit')
                                return True
                            reads.append(dict(body))
                            if failure == 'partial' and len(reads) == 2:
                                raise TimeoutError('readback unavailable')
                            return database[body['entity'], body['key']]
                    with patch('primitive_load.Client', FailingClient), patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]):
                        row = window(['a', 'b', 'c'], 'secret', family, 24, 'proof', 'write', 1, 1)
                    self.assertFalse(row['verified'])
                    count = 24 if failure == 'overwrite' else 1 if failure == 'constructor' else 2
                    self.assertEqual(len(row['acknowledged_writes']), count)
                    self.assertFalse(row['readback_probe_complete'])
                    if failure == 'overwrite':
                        self.assertEqual(len(writes), 25)
                        self.assertEqual(row['successful_requests'], 24)
                        self.assertEqual(row['errors'][0]['sequence'], 25)
                        self.assertEqual(row['errors'][0]['mutation_outcome'], 'unconfirmed')
                        observation = row['readback_observations'][0]
                        self.assertEqual(observation['expected_identity'], 'proof.0.1')
                        self.assertEqual(observation['expected_sha256'], hashlib.sha256(value_for('proof.0.1').encode()).hexdigest())
                        self.assertEqual(observation['observed_sha256'], hashlib.sha256(value_for('proof.0.25').encode()).hexdigest())
                        self.assertEqual(observation['matching_unconfirmed_identities'], ['proof.0.25'])
                        self.assertIn('write readback mismatch', row['verification_error'])
                    elif failure == 'partial':
                        self.assertEqual(len(row['readback_observations']), 1)
                        self.assertEqual(row['readback_probe_pending'],
                                         {'entity': 1, 'key': 'proof.0', 'expected_identity': 'proof.0.2'})
                    else:
                        self.assertEqual(row['readback_observations'], [])
                        self.assertIsNone(row['readback_probe_pending'])

    def test_sql_kv_write_readback_qualifies_with_wrapped_worker_keys(self):
        for family in ['sql', 'kv']:
            for concurrency in [1, 4, 16]:
                with self.subTest(family=family, concurrency=concurrency):
                    clock, database, lock = [100.0], {}, threading.Lock()
                    class VerifiedClient:
                        def __init__(self, *_): pass
                        def close(self): pass
                        def request(self, node, operation, body):
                            with lock:
                                if operation == 'write':
                                    database[body['entity'], body['key']] = body['value']
                                    clock[0] += 1 / (32 * concurrency)
                                    return True
                                if body['key'] == 'readseed':
                                    clock[0] += 1 / (32 * concurrency)
                                    return value_for('readseed')
                                # A history reads registers that may not be written yet.
                                return database.get((body['entity'], body['key']))
                    observed = []
                    with patch('primitive_load.Client', VerifiedClient), patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]):
                        for phase in phases(family):
                            if phase == 'history':
                                row = history_window(['a', 'b', 'c'], 'secret', family, 24, 'healthy.history', concurrency, 1)
                            else:
                                row = window(['a', 'b', 'c'], 'secret', family, 24, 'healthy.' + phase, phase, concurrency, 1)
                            row.update(family=family, repeat=0)
                            observed.append(row)
                    validate_rows(observed, family, SimpleNamespace(repetitions=1, concurrency=[concurrency], warmup=1, seconds=1), 24)
                    history = observed[-1]
                    self.assertTrue(history['history_verified'])
                    self.assertEqual({operation['op'] for operation in history['operations']}, {'read', 'write'})
                    for row in observed[:2]:
                        self.assertTrue(row['readback_probe_complete'])
                        self.assertEqual(sum(p['acknowledged'] for p in row['producer_workers']), row['successful_requests'])
                        self.assertEqual(len(row['acknowledged_writes']), row['verified_keys'])

    def test_sql_kv_complete_readback_of_wrong_or_missing_value_still_fails(self):
        for family in ['sql', 'kv']:
            for observed in ['wrong value', None]:
                with self.subTest(family=family, observed=observed):
                    clock = [100.0]
                    class MismatchedClient:
                        def __init__(self, *_): pass
                        def close(self): pass
                        def request(self, node, operation, body):
                            if operation == 'write':
                                clock[0] += 2
                                return True
                            return observed
                    with patch('primitive_load.Client', MismatchedClient), patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]):
                        row = window(['a', 'b', 'c'], 'secret', family, 24, 'mismatch', 'write', 1, 1)
                    self.assertFalse(row['verified'])
                    self.assertEqual(row['errors'], [])
                    self.assertTrue(row['readback_probe_complete'])
                    self.assertEqual(row['readback_observations'][0]['matching_unconfirmed_identities'], [])
                    self.assertEqual(row['readback_observations'][0]['observed_sha256'],
                                     hashlib.sha256(observed.encode()).hexdigest() if observed is not None else None)
                    self.assertIn('write readback mismatch', row['verification_error'])

    def test_queue_failures_keep_producer_and_partial_verifier_ledgers(self):
        for failure in ['constructor', 'delivery', 'metrics', 'partial-metrics', 'unknown-enqueue']:
            with self.subTest(failure=failure):
                attempted=[]
                instances=[]
                class FailingVerifier:
                    def __init__(self,*_):
                        instances.append(self)
                        if failure=='constructor' and len(instances)==2:
                            raise ValueError('verifier unavailable')
                    def close(self):pass
                    def request(self,node,operation,body):
                        if operation=='write':
                            attempted.append(body['messages'])
                            if len(attempted)==2:
                                raise TimeoutError('enqueue response lost')
                            return True
                        if operation=='deliveries':
                            if failure=='delivery' and node==1:
                                raise ValueError('delivery probe unavailable')
                            messages=attempted[0][:4] if failure=='delivery' else attempted[0]
                            return {m['id']:[hashlib.sha256(m['value'].encode()).hexdigest(),1]
                                    for m in messages} if node==0 else {}
                        if operation=='metrics':
                            if failure=='metrics' or (failure=='partial-metrics' and body['entity']==3):
                                raise ValueError('metrics probe unavailable')
                            return {'backlog':0,'dead':0}
                        raise AssertionError(operation)
                with patch('primitive_load.Client',FailingVerifier):
                    result=window(['a','b','c'],'secret','queue', 24,'queue-proof','enqueue',1,1)
                self.assertFalse(result['verified'])
                self.assertEqual(len(attempted),2)
                self.assertEqual(result['attempts'],2)
                self.assertEqual(result['successful_requests'],1)
                self.assertEqual(result['errors'][0]['mutation_outcome'],'unconfirmed')
                self.assertEqual(result['errors'][0]['sequence'],2)
                self.assertEqual(result['acknowledged_messages'],8)
                self.assertEqual(result['acknowledged_message_hashes'],
                                 {m['id']:hashlib.sha256(m['value'].encode()).hexdigest()
                                  for m in attempted[0]})
                self.assertEqual(result['attempted_batches'],
                                 {'queue-proof.0.1':attempted[0],'queue-proof.0.2':attempted[1]})
                self.assertEqual(result['queue_settlement_verified'],failure=='unknown-enqueue')
                self.assertEqual(result['queue_metrics_probe_complete'],failure=='unknown-enqueue')
                if failure=='constructor':
                    self.assertFalse(result['delivery_probe_complete'])
                    self.assertEqual(result['delivery_observations'],{})
                elif failure=='delivery':
                    self.assertFalse(result['delivery_probe_complete'])
                    observation=result['delivery_observations']['0']
                    self.assertEqual(observation['round'],1)
                    self.assertEqual(len(observation['messages']),4)
                elif failure=='unknown-enqueue':
                    self.assertTrue(result['delivery_set_verified'])
                    self.assertEqual(len(result['queue_metric_observations']),24)
                    self.assertIn('request failures retained',result['verification_error'])
                else:
                    self.assertTrue(result['delivery_probe_complete'])
                    # Probes are independent: every other entity's observation is retained.
                    self.assertEqual(set(result['queue_metric_observations']),
                                     {str(entity) for entity in range(24)} - {'3'}
                                     if failure=='partial-metrics' else set())
                    self.assertEqual(result['queue_metrics_probe_round'],1)

    def test_queue_complete_delivery_and_settlement_still_qualifies(self):
        clock=[100.0]
        messages={}
        class SettledClient:
            def __init__(self,*_):pass
            def close(self):pass
            def request(self,node,operation,body):
                if operation=='write':
                    for message in body['messages']:
                        messages[message['id']]=[hashlib.sha256(message['value'].encode()).hexdigest(),1]
                    clock[0]+=2
                    return True
                if operation=='deliveries':
                    return {key:value for key,value in messages.items()
                            if key.startswith(body['prefix'])} if node==0 else {}
                if operation=='metrics':return {'backlog':0,'dead':0}
                raise AssertionError(operation)
        observed=[]
        with patch('primitive_load.Client',SettledClient),patch('primitive_load.time.monotonic',side_effect=lambda:clock[0]):
            for phase in ['warmup','enqueue']:
                row=window(['a','b','c'],'secret','queue', 24,'settled.'+phase,phase,1,1)
                row.update(family='queue',repeat=0)
                observed.append(row)
        validate_rows(observed,'queue',SimpleNamespace(repetitions=1,concurrency=[1],warmup=1,seconds=1), 24)
        for row in observed:
            self.assertTrue(row['verified'])
            self.assertTrue(row['delivery_probe_complete'])
            self.assertTrue(row['delivery_set_verified'])
            self.assertTrue(row['queue_metrics_probe_complete'])
            self.assertTrue(row['queue_settlement_verified'])
            self.assertEqual(row['acknowledged_messages'],8)
            self.assertEqual(len(row['queue_metric_observations']),24)


def refusal_windows(family, refuse, commit_refused=False, read_refused=False):
    """Runs one complete C1 window set against an in-memory store. A write try
    for which `refuse(value, tries)` holds is refused; `commit_refused` models a
    server whose refusal claim is false because the write committed anyway."""
    clock, database, deliveries, tries, calls = [100.0], {}, {}, {}, []
    lock = threading.Lock()
    class Store:
        def __init__(self, *_): pass
        def close(self): pass
        def request(self, node, operation, body):
            with lock:
                calls.append((node, operation, copy.deepcopy(body)))
                if operation == 'write':
                    tries[body['value']] = tries.get(body['value'], 0) + 1
                    clock[0] += .2
                    refused = refuse(body['value'], tries[body['value']])
                    if refused and not commit_refused:
                        raise Refused('HTTP 503: {"outcome":"refused"}')
                    if family == 'queue':
                        for message in body['messages']:
                            deliveries[message['id']] = [hashlib.sha256(message['value'].encode()).hexdigest(), 1]
                    else:
                        database[body['entity'], body['key']] = body['value']
                    if refused:
                        raise Refused('HTTP 503: {"outcome":"refused"}')
                    clock[0] += .1
                    return True
                if operation == 'deliveries':
                    return {key: value for key, value in deliveries.items()
                            if key.startswith(body['prefix'])} if node == 0 else {}
                if operation == 'metrics':
                    return {'backlog': 0, 'dead': 0}
                if body['key'] == 'readseed':
                    clock[0] += .1
                    if read_refused:
                        raise Refused('HTTP 503: {"outcome":"refused"}')
                    return value_for('readseed')
                return database.get((body['entity'], body['key']))
    observed = []
    with (patch('primitive_load.Client', Store),
          patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]),
          patch('primitive_load.time.sleep', side_effect=lambda seconds: clock.__setitem__(0, clock[0] + seconds))):
        for phase in phases(family):
            if phase == 'history':
                row = history_window(['a', 'b', 'c'], 'secret', family, 24, 'refusal.' + phase, 1, 1)
            else:
                row = window(['a', 'b', 'c'], 'secret', family, 24, 'refusal.' + phase, phase, 1, 1)
            row.update(family=family, repeat=0)
            observed.append(row)
    return observed, calls


# Refusal tests drive complete warmup/write/read (or Queue) window matrices. The
# `cell` family's additional alarm phase is covered by AlarmBatchTests and the
# Workflow batch, which has no write window, by WorkflowBatchTests; an
# incomplete matrix would otherwise satisfy their expected ValueError trivially.
REFUSAL_FAMILIES = [family for family in FAMILIES if family not in ('cell', 'workflow')]


class FamilyModeTests(unittest.TestCase):
    def test_filesystem_blob_and_fetch_families_run_only_in_raft_modes(self):
        self.assertEqual(DEFAULT_FAMILIES, ['sql', 'kv', 'queue', 'cell'])
        self.assertEqual(sorted(set(FAMILIES) - set(DEFAULT_FAMILIES)), sorted(RAFT_ONLY_FAMILIES))
        require_family_modes(FAMILIES, ['raft-quorum', 'raft-s3'])
        require_family_modes(DEFAULT_FAMILIES, ['raft-quorum', 'fleet', 'bucket'])
        for family in RAFT_ONLY_FAMILIES:
            for mode in ['fleet', 'bucket']:
                with self.subTest(family=family, mode=mode):
                    with self.assertRaisesRegex(ValueError, 'run only in Raft modes'):
                        require_family_modes(['sql', family], ['raft-quorum', mode])


class DefiniteRefusalTests(unittest.TestCase):
    args = SimpleNamespace(repetitions=1, concurrency=[1], warmup=1, seconds=1)

    @staticmethod
    def second(family):
        """The value of each mutating window's second write."""
        phases = ['warmup', 'enqueue'] if family == 'queue' else ['warmup', 'write']
        return {value_for(f'refusal.{phase}.0.2') for phase in phases}

    def test_only_the_typed_application_refusal_is_definite(self):
        replies = []
        class Response:
            def __init__(self, status, body): self.status, self.body = status, body
            def read(self, _): return self.body
        class Connection:
            def __init__(self, *_, **__): pass
            def request(self, *_): pass
            def getresponse(self): return replies.pop(0)
            def close(self): pass
        with patch('primitive_load.http.client.HTTPConnection', Connection):
            client = Client(['a'], 'token')
            replies.append(Response(503, b'{"outcome":"refused","error":"Overloaded"}'))
            with self.assertRaises(Refused):
                client.request(0, 'write', {})
            for status, body in [(503, b'{"outcome":"unknown","error":"Overloaded"}'), (503, b'Overloaded'),
                                 (500, b'{"outcome":"refused"}'), (503, b'["refused"]'), (503, b'\xff')]:
                replies.append(Response(status, body))
                with self.subTest(status=status, body=body), self.assertRaises(ValueError) as caught:
                    client.request(0, 'write', {})
                self.assertNotIsInstance(caught.exception, Refused)
            replies.append(Response(200, b'true'))
            self.assertIs(client.request(0, 'write', {}), True)

    def test_transport_failure_closes_the_connection_and_propagates(self):
        events = []
        class Response:
            status = 200
            def read(self, _): return b'true'
        class Connection:
            def __init__(self, *_, **__): pass
            def request(self, *_):
                events.append('request')
                if events.count('request') == 1:
                    raise BrokenPipeError(32, 'Broken pipe')
            def getresponse(self): return Response()
            def close(self): events.append('close')
        with patch('primitive_load.http.client.HTTPConnection', Connection):
            client = Client(['a'], 'token')
            # The failure is never converted into a refusal or a success.
            with self.assertRaises(BrokenPipeError):
                client.request(0, 'setup', {})
            self.assertEqual(events, ['request', 'close'])
            # The closed connection reconnects on its next request.
            self.assertIs(client.request(0, 'setup', {}), True)
            self.assertEqual(events, ['request', 'close', 'request'])

    def test_refused_write_retries_its_identity_until_acknowledged(self):
        for family in REFUSAL_FAMILIES:
            with self.subTest(family=family):
                second = self.second(family)
                observed, calls = refusal_windows(family, lambda value, tries: value in second and tries <= 2)
                validate_rows(observed, family, self.args, 24)
                for row in observed[:2]:
                    self.assertTrue(row['verified'])
                    self.assertEqual((row['attempts'], row['successful_requests'], row['errors']), (2, 2, []))
                    self.assertEqual((row['refusals'], len(row['refusal_latency_us']), row['refused_writes']), (2, 2, []))
                    # Latency runs from the first try, so it covers both refusals.
                    self.assertGreaterEqual(row['success_latency_us'][1], sum(row['refusal_latency_us']))
                    tries = [call for call in calls if call[1] == 'write'
                             and call[2]['value'] == value_for(row['prefix'] + '.0.2')]
                    self.assertEqual(len(tries), 3)
                    self.assertTrue(all(call == tries[0] for call in tries))
                    self.assertEqual(tries[0][0], 2)

    def test_write_refused_until_window_end_is_definite_and_absent(self):
        for family in REFUSAL_FAMILIES:
            with self.subTest(family=family):
                second = self.second(family)
                observed, _ = refusal_windows(family, lambda value, tries: value in second)
                validate_rows(observed, family, self.args, 24)
                for row in observed[:2]:
                    identity = row['prefix'] + '.0.2'
                    self.assertTrue(row['verified'])
                    self.assertEqual((row['attempts'], row['successful_requests'], row['errors']), (1, 1, []))
                    self.assertEqual(row['refusals'], 4)
                    self.assertEqual([(item['worker'], item['sequence'], item['entity'], item['identity'], item['tries'])
                                      for item in row['refused_writes']], [(0, 2, 1, identity, 4)])
                    if family == 'queue':
                        self.assertNotIn(identity, row['attempted_batches'])
                        self.assertEqual(row['delivered_messages'], 8)
                    else:
                        self.assertEqual(row['producer_workers'],
                                         [{'worker': 0, 'attempts': 1, 'acknowledged': 1, 'refused': 1}])
                        # Its key has no acknowledgement, so readback proves it was never written.
                        self.assertEqual(row['readback_observations'][-1], {
                            'entity': 1, 'key': row['prefix'] + '.0', 'expected_identity': None,
                            'expected_sha256': None, 'observed_type': 'NoneType', 'observed_sha256': None,
                            'matching_unconfirmed_identities': [], 'matching_refused_identities': []})

    def test_refusal_claim_contradicted_by_the_store_cannot_qualify(self):
        for family in REFUSAL_FAMILIES:
            with self.subTest(family=family):
                second = self.second(family)
                observed, _ = refusal_windows(family, lambda value, tries: value in second, commit_refused=True)
                row = observed[0]
                self.assertFalse(row['verified'])
                if family == 'queue':
                    self.assertEqual(row['extra_messages'], [f"{row['prefix']}.0.2.{item}" for item in range(8)])
                    self.assertIn('Queue delivery set/body differs', row['verification_error'])
                else:
                    self.assertEqual(row['readback_observations'][-1]['matching_refused_identities'],
                                     [row['prefix'] + '.0.2'])
                    self.assertIn('write readback mismatch', row['verification_error'])

    def test_refused_read_is_a_failed_read_without_retry(self):
        observed, calls = refusal_windows('kv', lambda *_: False, read_refused=True)
        row = observed[2]
        self.assertFalse(row['verified'])
        self.assertEqual(len([call for call in calls if call[2].get('key') == 'readseed']), 1)
        self.assertEqual((row['refusals'], row['errors'][0]['mutation_outcome']), (0, 'read_failed'))

    def test_refusal_followed_by_unknown_outcome_stops_the_worker(self):
        clock, database, writes = [100.0], {}, []
        class Store:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, body):
                if operation == 'read':
                    return database.get((body['entity'], body['key']))
                writes.append(copy.deepcopy(body))
                clock[0] += .2
                if len(writes) == 2:
                    raise Refused('HTTP 503: {"outcome":"refused"}')
                if len(writes) == 3:
                    raise TimeoutError('response lost after possible commit')
                database[body['entity'], body['key']] = body['value']
                return True
        with (patch('primitive_load.Client', Store),
              patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]),
              patch('primitive_load.time.sleep')):
            row = window(['a', 'b', 'c'], 'secret', 'sql', 24, 'mixed', 'write', 1, 1)
        self.assertFalse(row['verified'])
        self.assertEqual(writes[1], writes[2])
        self.assertEqual((len(writes), row['attempts'], row['successful_requests']), (3, 2, 1))
        self.assertEqual((row['refusals'], row['refused_writes']), (1, []))
        self.assertEqual([(error['sequence'], error['mutation_outcome']) for error in row['errors']],
                         [(2, 'unconfirmed')])
        self.assertIn('request failures retained', row['verification_error'])

    def test_manipulated_refusal_ledgers_cannot_qualify(self):
        for family in REFUSAL_FAMILIES:
            second = self.second(family)
            valid, _ = refusal_windows(family, lambda value, tries: value in second)
            validate_rows(valid, family, self.args, 24)
            mutations = ['count', 'summary', 'negative', 'tries', 'identity', 'duplicate']
            mutations += ['attempted'] if family == 'queue' else ['sequence', 'producer', 'absent-probe', 'visible', 'read']
            for mutation in mutations:
                value = copy.deepcopy(valid)
                row = value[1]
                refused = row['refused_writes'][0]
                if mutation == 'count': row['refusals'] += 1
                elif mutation == 'summary': row['refusal_latency']['max_ms'] = -1
                elif mutation == 'negative':
                    row['refusal_latency_us'][0] = -1
                    row['refusal_latency'] = latency_summary(row['refusal_latency_us'])
                elif mutation == 'tries': refused['tries'] = 0
                elif mutation == 'identity': refused['identity'] = row['prefix'] + '.0.3'
                elif mutation == 'duplicate': row['refused_writes'].append(copy.deepcopy(refused))
                elif mutation == 'attempted': row['attempted_batches'][refused['identity']] = []
                elif mutation == 'sequence': refused.update(sequence=3, identity=row['prefix'] + '.0.3')
                elif mutation == 'producer': row['producer_workers'][0]['refused'] = 0
                elif mutation == 'absent-probe': row['readback_observations'].pop()
                elif mutation == 'visible':
                    row['readback_observations'][-1].update(observed_type='str', observed_sha256=refused['value_sha256'],
                                                            matching_refused_identities=[refused['identity']])
                else:
                    read = value[2]
                    read.update(refusals=1, refusal_latency_us=[5], refusal_latency=latency_summary([5]))
                with self.subTest(family=family, mutation=mutation), self.assertRaises(ValueError):
                    validate_rows(value, family, self.args, 24)





class WorkflowBatchTests(unittest.TestCase):
    """A fake Workflow binding: each create starts one instance whose echo completes."""

    def batch(self, fault=None, entities=6):
        lock = threading.Lock()
        instances, statuses = {}, {}

        class WorkflowClient:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, body):
                entity = body['entity']
                with lock:
                    if operation == 'create':
                        if fault == 'create-lost' and entity == 2:
                            raise TimeoutError('create response lost')
                        if fault == 'refused-once' and entity == 3 and body['id'] not in instances:
                            instances[body['id']] = None
                            raise Refused('definite refusal')
                        instances[body['id']] = body['value']
                        return True
                    if operation == 'status':
                        statuses[entity] = statuses.get(entity, 0) + 1
                        value = instances[body['id']]
                        # Each instance runs for two status reads, then completes.
                        if statuses[entity] < 3 or (fault == 'stuck' and entity == 4):
                            return {'state': 'running', 'output': None, 'error': None}
                        if fault == 'errored' and entity == 5:
                            return {'state': 'errored', 'output': None, 'error': 'echo failed'}
                        echoed = value_for('another instance') if fault == 'mismatch' and entity == 1 else value
                        return {'state': 'complete', 'error': None,
                                'output': {'value': echoed, 'attempt': 2 if fault == 'retried' and entity == 0 else 1}}
                raise AssertionError(operation)
        clock = [100.0]
        def monotonic():
            clock[0] += 0.001 if fault is None else 1.0
            return clock[0]
        with (patch('primitive_load.Client', WorkflowClient), patch('primitive_load.time.monotonic', side_effect=monotonic),
              patch('primitive_load.time.sleep')):
            row = workflow_batch(['a', 'b', 'c'], 'secret', entities, 'case.0.4.workflow', 2)
        row.update(family='workflow', repeat=0)
        return row, instances

    def test_every_identity_creates_one_instance_that_echoes_exactly(self):
        from primitive_compare import validate_workflow_row
        row, instances = self.batch()
        self.assertTrue(row['verified'], row.get('verification_error'))
        self.assertEqual(row['created_instances'], {str(e): f'case_0_4_workflow_{e}' for e in range(6)})
        self.assertEqual(len(instances), 6)
        self.assertEqual((row['incomplete_instances'], row['failed_instances'], row['mismatched_outputs'],
                          row['retried_steps']), ([], [], [], []))
        validate_workflow_row(row, 6)
        with self.assertRaises(ValueError):
            validate_workflow_row(row, 7)

    def test_a_definite_refusal_reissues_the_same_instance(self):
        from primitive_compare import validate_workflow_row
        row, instances = self.batch('refused-once')
        self.assertTrue(row['verified'], row.get('verification_error'))
        self.assertEqual((row['refusals'], row['refused_creates']), (1, []))
        self.assertEqual(len(instances), 6)
        validate_workflow_row(row, 6)

    def test_lost_failed_or_mismatched_instances_cannot_qualify(self):
        from primitive_compare import validate_workflow_row
        for fault, field in [('create-lost', 'errors'), ('stuck', 'incomplete_instances'),
                             ('errored', 'failed_instances'), ('mismatch', 'mismatched_outputs')]:
            with self.subTest(fault=fault):
                row, _ = self.batch(fault)
                self.assertFalse(row['verified'])
                self.assertTrue(row[field], row)
                with self.assertRaises(ValueError):
                    validate_workflow_row(row, 6)
        # A re-executed step is evidence, not a failure.
        row, _ = self.batch('retried')
        self.assertTrue(row['verified'], row.get('verification_error'))
        self.assertEqual(row['retried_steps'], [0])

    def test_workflow_ledgers_cannot_be_manipulated(self):
        from primitive_compare import validate_workflow_row
        valid, _ = self.batch()
        mutations = {
            'output': lambda row: row['status_observations']['1']['value']['output'].update(value='x'),
            'state': lambda row: row['status_observations']['1']['value'].update(state='running'),
            'missing': lambda row: row['status_observations'].pop('2'),
            'duplicate': lambda row: row['created_instances'].update({'3': row['created_instances']['4']}),
            'refused': lambda row: row['refused_creates'].append({'entity': 1}),
            'rate': lambda row: row.update(requests_per_second=row['requests_per_second'] * 2),
        }
        for name, mutate in mutations.items():
            row = copy.deepcopy(valid)
            mutate(row)
            with self.subTest(mutation=name), self.assertRaises(ValueError):
                validate_workflow_row(row, 6)


class AlarmBatchTests(unittest.TestCase):
    """A fake Raft cell: claims and firing records follow the native-work row."""
    LEASE_MS = 6000

    def batch(self, fault=None, entities=6):
        lock = threading.Lock()
        cells = {}
        probes = {}
        arms = self.arm_calls = []
        server = [1_000_000]
        lease_ms = self.LEASE_MS

        def installed(state):
            return {'due_ms': state['due'], 'attempts': state['attempts'], 'retry': 0,
                    'counted_retry': 0, 'claimed': state['claimed']}

        class AlarmClient:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, body):
                entity = body['entity']
                with lock:
                    server[0] += 100
                    state = cells.setdefault(entity, {'fired': {}, 'firings': {}, 'label': None})
                    if operation == 'arm':
                        arms.append((node, copy.deepcopy(body)))
                        tries = sum(1 for _, sent in arms if sent['entity'] == entity)
                        if fault == 'arm' and entity == 2:
                            raise TimeoutError('arm response lost')
                        # A definite refusal never installs the alarm.
                        if entity == 2 and (fault == 'arm-refused-always'
                                            or (fault == 'arm-refused' and tries <= 2)
                                            or (fault == 'arm-refused-then-lost' and tries == 1)):
                            raise Refused('HTTP 503: {"outcome":"refused"}')
                        if fault == 'arm-refused-then-lost' and entity == 2:
                            raise TimeoutError('arm response lost after a refusal')
                        state.update(label=body['label'], scheduled=server[0] + body['after_ms'],
                                     due=server[0] + body['after_ms'], attempts=0, claimed=False)
                        return True
                    if operation == 'fired':
                        probes[entity] = probes.get(entity, 0) + 1
                        if fault == 'probe-once' and entity == 5 and probes[entity] == 1:
                            raise TimeoutError('probe reply lost')
                        if fault == 'probe-always' and entity == 5:
                            raise TimeoutError('probe unavailable')
                        # Refused for one whole polling pass, then served.
                        if fault == 'probe-refused' and entity == 5 and probes[entity] <= PROBE_ATTEMPTS:
                            raise TimeoutError('probe refused while firings drain')
                        # Served while polling, then refused once per pass during confirmation.
                        if (fault == 'confirm-refused' and entity == 5 and probes[entity] > 1
                                and probes[entity] <= 1 + PROBE_ATTEMPTS):
                            raise TimeoutError('confirmation refused while firings drain')
                        label = state['label']
                        pending = fault == 'pending' and entity == 3
                        if fault == 'late' and entity == 4 and label is not None and probes[entity] <= 6:
                            # A lease loop: each second probe sees a fresh claim
                            # whose callback never completes before its lease.
                            pending = True
                            if probes[entity] % 2 == 0:
                                state.update(attempts=state['attempts'] + 1, claimed=True,
                                             due=server[0] + lease_ms)
                        if label is not None and not pending and label not in state['firings']:
                            state.update(attempts=state['attempts'] + 1, claimed=True)
                            state['firings'][label] = {'scheduled_ms': state['scheduled'], 'fired_ms': server[0],
                                                       'alarm': installed(state)}
                            state['label'] = None
                        fired = {label: (2 if fault == 'duplicate' and entity == 1 else
                                         0 if fault == 'missing' and entity == 4 else 1)
                                 for label in state['firings']}
                        return {'fired': fired, 'pending': pending, 'now_ms': server[0],
                                'next_due_ms': state['due'] if pending else None,
                                'scheduled_ms': state['scheduled'] if pending else None,
                                'alarm': installed(state) if pending else None,
                                'firings': copy.deepcopy(state['firings'])}
                raise AssertionError(operation)
        clock = [100.0]
        def monotonic():
            clock[0] += 0.001 if fault is None else 1.0
            return clock[0]
        with (patch('primitive_load.Client', AlarmClient), patch('primitive_load.time.monotonic', side_effect=monotonic),
              patch('primitive_load.time.sleep')):
            row = alarm_batch(['a', 'b', 'c'], 'secret', entities, 'alarm.case', 2)
        row.update(family='cell', repeat=0)
        return row

    def test_every_cell_fires_its_label_exactly_once(self):
        from primitive_compare import validate_alarm_row
        row = self.batch()
        self.assertTrue(row['verified'], row.get('verification_error'))
        self.assertEqual(row['armed_labels'], {str(e): f'alarm.case.{e}' for e in range(6)})
        self.assertEqual((row['pending_alarm_states'], row['retried_firings']), ([], []))
        self.assertEqual(set(row['fire_lateness_ms']), {str(e) for e in range(6)})
        validate_alarm_row(row, 6)
        with self.assertRaises(ValueError):
            validate_alarm_row(row, 7)
        tampered = copy.deepcopy(row)
        tampered['fired_observations']['0']['value']['fired']['alarm.case.0'] = 2
        with self.assertRaises(ValueError):
            validate_alarm_row(tampered, 6)

    def test_firing_records_and_lateness_cannot_be_manipulated(self):
        from primitive_compare import validate_alarm_row
        valid = self.batch()
        validate_alarm_row(valid, 6)
        def firing(row):
            return row['fired_observations']['1']['value']['firings']['alarm.case.1']
        mutations = {
            'late': lambda row: firing(row).update(fired_ms=firing(row)['fired_ms'] + 1),
            'summary': lambda row: row['fire_lateness'].update(max_ms=-1),
            'record': lambda row: row['fired_observations']['1']['value']['firings'].clear(),
            'unclaimed': lambda row: firing(row)['alarm'].update(claimed=False),
            'retry': lambda row: firing(row)['alarm'].update(retry=1),
            'counted': lambda row: firing(row)['alarm'].update(counted_retry=1),
            'retried': lambda row: row['retried_firings'].append({'entity': 1}),
            'installed': lambda row: row['fired_observations']['1']['value'].update(next_due_ms=5),
            'pending-state': lambda row: row['pending_alarm_states'].append({'entity': 1}),
        }
        for name, mutate in mutations.items():
            row = copy.deepcopy(valid)
            mutate(row)
            with self.subTest(mutation=name), self.assertRaises(ValueError):
                validate_alarm_row(row, 6)

    def test_a_late_alarm_keeps_its_claims_and_due_times(self):
        from primitive_compare import validate_alarm_row
        row = self.batch('late')
        self.assertTrue(row['verified'], row.get('verification_error'))
        validate_alarm_row(row, 6)
        trace = row['pending_traces']['4']
        self.assertEqual(set(row['pending_traces']), {'4'})
        self.assertEqual(trace['count'], 6)
        # Three claims each change the installed counters; repeats are dropped.
        self.assertEqual([(sample['alarm']['attempts'], sample['alarm']['claimed']) for sample in trace['samples']],
                         [(0, False), (1, True), (2, True), (3, True)])
        self.assertTrue(all(sample['next_due_ms'] == sample['alarm']['due_ms'] for sample in trace['samples']))
        self.assertEqual(row['retried_firings'], [{'entity': 4, 'attempts': 4, 'retry': 0, 'counted_retry': 0}])
        self.assertGreater(row['fire_lateness_ms']['4'], max(row['fire_lateness_ms'][str(e)] for e in (0, 1, 2, 3, 5)))
        tampered = copy.deepcopy(row)
        tampered['pending_traces']['4']['samples'][1]['next_due_ms'] += 1
        with self.assertRaises(ValueError):
            validate_alarm_row(tampered, 6)

    def test_a_still_pending_alarm_reports_its_due_time_and_counters(self):
        row = self.batch('pending')
        self.assertFalse(row['verified'])
        self.assertEqual(row['pending_alarms'], [3])
        [state] = row['pending_alarm_states']
        self.assertEqual(state['entity'], 3)
        self.assertEqual(state['next_due_ms'], state['alarm']['due_ms'])
        # The fake never claims it, so its due time has passed with no wake.
        self.assertGreater(state['now_ms'], state['next_due_ms'])
        self.assertEqual((state['alarm']['attempts'], state['alarm']['claimed']), (0, False))
        self.assertEqual(row['pending_traces']['3']['count'], row['fired_probe_round'])

    def test_pending_samples_keep_changes_and_heartbeats_within_bound(self):
        trace = {'count': 0, 'samples': []}
        alarm = {'due_ms': 1, 'attempts': 0, 'retry': 0, 'counted_retry': 0, 'claimed': False}
        for index in range(MAX_PENDING_SAMPLES * 4):
            offset = index * (PENDING_HEARTBEAT_MS // 2)
            retain_pending(trace, {'round': index + 1, 'offset_ms': offset, 'now_ms': offset,
                                   'next_due_ms': 1, 'alarm': alarm})
        self.assertEqual(trace['count'], MAX_PENDING_SAMPLES * 4)
        self.assertEqual(len(trace['samples']), MAX_PENDING_SAMPLES)
        # The first sample survives; later ones are one heartbeat apart.
        self.assertEqual(trace['samples'][0]['round'], 1)
        self.assertEqual(trace['samples'][-1]['round'], MAX_PENDING_SAMPLES * 4 - 1)
        changed = dict(alarm, attempts=1, claimed=True)
        retain_pending(trace, {'round': 999, 'offset_ms': trace['samples'][-1]['offset_ms'], 'now_ms': 0,
                               'next_due_ms': 1, 'alarm': changed})
        self.assertEqual(trace['samples'][-1]['round'], 999)

    def test_alarm_state_counts_claims_only_on_raft(self):
        from primitive_compare import valid_alarm_state
        runtime = {'due_ms': 5, 'attempts': None, 'retry': 2, 'counted_retry': 1, 'claimed': None}
        self.assertTrue(valid_alarm_state(runtime) and valid_alarm_state(runtime, running=True))
        raft = {'due_ms': 5, 'attempts': 2, 'retry': 1, 'counted_retry': 1, 'claimed': True}
        self.assertTrue(valid_alarm_state(raft, running=True))
        for change in [{'retry': 2}, {'claimed': None}, {'attempts': None}, {'counted_retry': 2},
                       {'due_ms': -1}, {'retry': True}, {'claimed': 1}]:
            with self.subTest(change=change):
                self.assertFalse(valid_alarm_state(dict(raft, **change), running=True))
        self.assertTrue(valid_alarm_state(dict(raft, claimed=False, retry=2)))
        self.assertFalse(valid_alarm_state(dict(raft, claimed=False), running=True))

    def test_lost_duplicate_or_pending_alarms_cannot_qualify(self):
        from primitive_compare import validate_alarm_row
        for fault, field in [('duplicate', 'duplicate_alarms'), ('missing', 'missing_alarms'), ('pending', 'pending_alarms')]:
            with self.subTest(fault=fault):
                row = self.batch(fault)
                self.assertFalse(row['verified'])
                self.assertTrue(row[field])
                with self.assertRaises(ValueError):
                    validate_alarm_row(row, 6)

    def test_unknown_arm_outcome_retains_its_label_and_refuses(self):
        from primitive_compare import validate_alarm_row
        row = self.batch('arm')
        self.assertFalse(row['verified'])
        self.assertEqual([error['label'] for error in row['errors']], ['alarm.case.2'])
        self.assertEqual(row['errors'][0]['mutation_outcome'], 'unconfirmed')
        self.assertNotIn('2', row['armed_labels'])
        with self.assertRaises(ValueError):
            validate_alarm_row(row, 6)

    def test_refused_arm_resends_its_label_until_installed(self):
        from primitive_compare import validate_alarm_row
        row = self.batch('arm-refused')
        self.assertTrue(row['verified'], row.get('verification_error'))
        validate_alarm_row(row, 6)
        self.assertEqual((row['attempts'], row['successful_requests'], row['errors']), (6, 6, []))
        self.assertEqual((row['refusals'], len(row['refusal_latency_us']), row['refused_arms']), (2, 2, []))
        # Latency runs from the first try, so the arm covers both refusals.
        self.assertGreaterEqual(max(row['success_latency_us']), sum(row['refusal_latency_us']))
        # Every try was the same arm, sent to the same ingress.
        tries = [call for call in self.arm_calls if call[1]['entity'] == 2]
        self.assertEqual(len(tries), 3)
        self.assertTrue(all(call == tries[0] for call in tries))
        self.assertEqual(row['armed_labels']['2'], 'alarm.case.2')

    def test_arm_refused_until_the_deadline_is_definite_and_unarmed(self):
        from primitive_compare import validate_alarm_row
        row = self.batch('arm-refused-always')
        self.assertFalse(row['verified'])
        self.assertIn('still refused at the arming deadline', row['verification_error'])
        self.assertEqual(row['errors'], [])
        [refused] = row['refused_arms']
        self.assertEqual((refused['entity'], refused['label'], refused['tries']), (2, 'alarm.case.2', row['refusals']))
        self.assertGreater(row['refusals'], 2)
        # The other cells still arm and fire exactly once.
        self.assertEqual(set(row['armed_labels']), {'0', '1', '3', '4', '5'})
        self.assertEqual((row['missing_alarms'], row['duplicate_alarms'], row['pending_alarms']), ([], [], []))
        with self.assertRaises(ValueError):
            validate_alarm_row(row, 6)

    def test_refused_arm_followed_by_an_unknown_outcome_stops_its_worker(self):
        row = self.batch('arm-refused-then-lost')
        self.assertFalse(row['verified'])
        self.assertEqual((row['refusals'], row['refused_arms']), (1, []))
        self.assertEqual([(error['label'], error['mutation_outcome']) for error in row['errors']],
                         [('alarm.case.2', 'unconfirmed')])
        tries = [call for call in self.arm_calls if call[1]['entity'] == 2]
        self.assertEqual(len(tries), 2)
        self.assertEqual(tries[0], tries[1])
        self.assertIn('request failures retained', row['verification_error'])

    def test_alarm_refusal_ledgers_cannot_be_manipulated(self):
        from primitive_compare import validate_alarm_row
        valid = self.batch('arm-refused')
        validate_alarm_row(valid, 6)

        def negative(row):
            row['refusal_latency_us'][0] = -1
            row['refusal_latency'] = latency_summary(row['refusal_latency_us'])
        mutations = {
            'count': lambda row: row.update(refusals=row['refusals'] + 1),
            'summary': lambda row: row['refusal_latency'].update(max_ms=-1),
            'negative': negative,
            'samples': lambda row: row.pop('refusal_latency_us'),
            'refused': lambda row: row['refused_arms'].append(
                {'worker': 0, 'entity': 2, 'label': 'alarm.case.2', 'tries': 1, 'error': 'refused'}),
            'ledger': lambda row: row.pop('refused_arms'),
        }
        for name, mutate in mutations.items():
            row = copy.deepcopy(valid)
            mutate(row)
            with self.subTest(mutation=name), self.assertRaises(ValueError):
                validate_alarm_row(row, 6)

    def test_transient_probe_failures_retry_and_persistent_ones_fail(self):
        from primitive_compare import validate_alarm_row
        row = self.batch('probe-once')
        self.assertTrue(row['verified'], row.get('verification_error'))
        self.assertEqual([retry['entity'] for retry in row['fired_probe_retries']], [5])
        validate_alarm_row(row, 6)
        row = self.batch('probe-always')
        self.assertFalse(row['verified'])
        self.assertIn('probe unavailable', row['verification_error'])
        self.assertLessEqual(len(row['fired_probe_retries']), MAX_RETAINED_PROBE_RETRIES)
        self.assertGreater(row['fired_probe_retry_count'], len(row['fired_probe_retries']))
        with self.assertRaises(ValueError):
            validate_alarm_row(row, 6)

    def test_refused_probes_are_reissued_in_later_passes_of_the_same_oracle(self):
        from primitive_compare import validate_alarm_row
        for fault in ['probe-refused', 'confirm-refused']:
            with self.subTest(fault=fault):
                row = self.batch(fault)
                self.assertTrue(row['verified'], row.get('verification_error'))
                self.assertEqual(row['fired_probe_retry_count'], PROBE_ATTEMPTS)
                self.assertEqual({retry['entity'] for retry in row['fired_probe_retries']}, {5})
                # Every cell, including the refused one, is confirmed in the final round.
                validate_alarm_row(row, 6)



def digest(identity):
    return hashlib.sha256(value_for(identity).encode()).hexdigest()


def write_op(identity, start, end, outcome='ok', worker=0, key='r'):
    return {'op': 'write', 'worker': worker, 'entity': 0, 'key': key, 'identity': identity,
            'outcome': outcome, 'start_ns': start, 'end_ns': end}


def read_op(observed, start, end, worker=1, key='r'):
    return {'op': 'read', 'worker': worker, 'entity': 0, 'key': key,
            'observed_sha256': None if observed is None else digest(observed), 'start_ns': start, 'end_ns': end}


class HistoryCheckerTests(unittest.TestCase):
    """Single-writer register histories: unique values, one client clock."""

    def kinds(self, operations, resolutions=None):
        return [violation['kind'] for violation in history_violations(operations, resolutions or {})]

    def test_reads_overlapping_a_write_may_observe_either_value(self):
        writes = [write_op('w1', 0, 10), write_op('w2', 20, 30)]
        for observed in ['w1', 'w2']:
            with self.subTest(observed=observed):
                self.assertEqual(self.kinds(writes + [read_op(observed, 15, 25)]), [])
        self.assertEqual(self.kinds(writes + [read_op(None, 0, 5), read_op('w2', 31, 40)]), [])

    def test_stale_future_and_foreign_reads_are_violations(self):
        writes = [write_op('w1', 0, 10), write_op('w2', 20, 30)]
        self.assertEqual(self.kinds(writes + [read_op('w1', 31, 40)]), ['stale read'])
        self.assertEqual(self.kinds(writes + [read_op(None, 11, 12)]), ['stale read'])
        self.assertEqual(self.kinds(writes + [read_op('w2', 12, 15)]), ['future read'])
        self.assertEqual(self.kinds(writes + [read_op('other', 12, 15)]), ['value never written'])

    def test_new_old_inversion_between_reads_is_a_violation(self):
        writes = [write_op('w1', 0, 10), write_op('w2', 20, 30)]
        # Both reads overlap w2, but the later one returns the older value.
        self.assertEqual(self.kinds(writes + [read_op('w2', 21, 22), read_op('w1', 23, 29, worker=2)]),
                         ['new-old inversion'])
        self.assertEqual(self.kinds(writes + [read_op('w1', 21, 24), read_op('w2', 23, 29, worker=2)]), [])

    def test_unconfirmed_and_refused_writes_follow_their_resolution(self):
        writes = [write_op('w1', 0, 10), write_op('w2', 20, None, outcome='unconfirmed')]
        late = read_op('w2', 100, 110)
        self.assertEqual(self.kinds(writes + [late], {'w2': 'committed'}), [])
        self.assertEqual(self.kinds(writes + [late], {'w2': 'not_committed'}), ['value never written'])
        self.assertEqual(self.kinds(writes + [read_op('w1', 100, 110)], {'w2': 'not_committed'}), [])
        self.assertEqual(self.kinds(writes + [read_op('w1', 100, 110)]), ['unresolved write'])
        refused = [write_op('w1', 0, 10), write_op('w2', 20, 30, outcome='refused')]
        self.assertEqual(self.kinds(refused + [read_op('w2', 40, 50)]), ['value never written'])

    def test_a_register_has_one_writer_and_sequential_writes(self):
        self.assertEqual(self.kinds([write_op('w1', 0, 10), write_op('w2', 20, 30, worker=1)]), ['multiple writers'])
        self.assertEqual(self.kinds([write_op('w1', 0, 10), write_op('w2', 5, 30)]), ['overlapping writes'])

    def test_quiesced_reads_resolve_an_unconfirmed_write(self):
        self.assertEqual(resolution('new', 'old', 'new'), 'committed')
        self.assertEqual(resolution('new', 'old', 'old'), 'not_committed')
        self.assertEqual(resolution('new', None, None), 'not_committed')
        self.assertEqual(resolution('new', 'old', 'other'), 'unresolved')


def replica(node, applied=7, root='aa', leader=1, persisted=None):
    return {'term': 3, 'leader': leader, 'role': 'Leader' if node == leader else 'Voter', 'membership_revision': 1,
            'applied': {'index': applied, 'term': 3}, 'committed': applied,
            'persisted': applied if persisted is None else persisted,
            'manifest_position': {'index': applied, 'term': 3}, 'manifest_root': root, 'cells': 8}


def voters(overrides=None):
    return [{'node': node, 'groups': [replica(node, **(overrides or {}).get(node, {}))]} for node in (1, 2, 3)]


class ConvergenceTests(unittest.TestCase):
    def test_quiesced_equal_manifests_converge(self):
        self.assertEqual(convergence_round(voters()), (True, []))

    def test_lagging_or_uncommitted_voters_are_not_yet_settled(self):
        self.assertEqual(convergence_round(voters({2: {'applied': 6}})), (False, []))
        self.assertEqual(convergence_round(voters({1: {'persisted': 8}})), (False, []))
        self.assertEqual(convergence_round(voters({3: {'leader': 2}})), (False, []))

    def test_equal_positions_with_different_roots_diverge(self):
        settled, divergent = convergence_round(voters({3: {'root': 'bb'}}))
        self.assertTrue(settled)
        self.assertEqual([item['group'] for item in divergent], [0])

    def test_incomplete_inventory_refuses(self):
        observations = voters()
        observations[2]['groups'] = []
        with self.assertRaisesRegex(ValueError, 'group inventory'):
            convergence_round(observations)
        with self.assertRaisesRegex(ValueError, 'three voter'):
            convergence_round(voters()[:2])

    def poll(self, rounds):
        replies = [json.dumps(observation).encode() for round_ in rounds for observation in round_]
        class Response:
            status = 200
            def __init__(self, body): self.body = body
            def read(self, _): return self.body
        class Connection:
            def __init__(self, *_, **__): pass
            def request(self, *_, **__): pass
            def getresponse(self): return Response(replies.pop(0))
            def close(self): pass
        with patch('primitive_load.http.client.HTTPConnection', Connection), patch('primitive_load.time.sleep'):
            return await_convergence(['a', 'b', 'c'], 'token')

    def test_polling_waits_for_quiescence_then_fails_on_divergence(self):
        evidence = self.poll([voters({2: {'applied': 6}}), voters()])
        self.assertEqual((evidence['rounds'], evidence['settled'], evidence['divergent']), (2, True, []))
        with self.assertRaisesRegex(ConvergenceError, 'replica divergence') as caught:
            self.poll([voters({1: {'root': 'bb'}})])
        self.assertEqual(caught.exception.evidence['divergent'][0]['group'], 0)

    def test_raft_rows_require_recorded_convergence(self):
        args = SimpleNamespace(repetitions=1, concurrency=[1], warmup=3, seconds=3)
        observed = rows()
        with self.assertRaisesRegex(ValueError, 'did not converge'):
            validate_rows(observed, 'sql', args, 24, raft=True)
        for row in observed:
            if row['phase'] != 'read':
                row['convergence'] = {'settled': True, 'divergent': [], 'observations': voters()}
        validate_rows(observed, 'sql', args, 24, raft=True)
        observed[1]['convergence']['observations'] = voters({2: {'root': 'bb'}})
        with self.assertRaisesRegex(ValueError, 'did not converge'):
            validate_rows(observed, 'sql', args, 24, raft=True)


class AmbiguityResolutionTests(unittest.TestCase):
    """An unconfirmed write is resolved after quiescence, never retried."""

    def write_window(self, fate):
        clock, database, writes = [100.0], {}, []
        class Store:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, body):
                if operation == 'read':
                    return database.get((body['entity'], body['key']))
                writes.append(copy.deepcopy(body))
                clock[0] += .3
                if len(writes) == 3:
                    if fate == 'committed':
                        database[body['entity'], body['key']] = body['value']
                    elif fate == 'foreign':
                        database[body['entity'], body['key']] = 'x' * 256
                    raise Unconfirmed('HTTP 503: deadline', {'client': 'ab' * 16, 'sequence': 9, 'target': None})
                database[body['entity'], body['key']] = body['value']
                return True
        settled = {'settled': True, 'divergent': [], 'observations': voters()}
        with (patch('primitive_load.Client', Store), patch('primitive_load.await_convergence', return_value=settled),
              patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]), patch('primitive_load.time.sleep')):
            row = window(['a', 'b', 'c'], 'secret', 'kv', 2, 'ambiguous', 'write', 1, 1, admin=['x', 'y', 'z'])
        return row, writes

    def test_each_unconfirmed_write_resolves_by_its_identity(self):
        for fate, expected in [('committed', 'committed'), ('lost', 'not_committed'), ('foreign', 'unresolved')]:
            with self.subTest(fate=fate):
                row, writes = self.write_window(fate)
                self.assertEqual(len(writes), 3)
                self.assertFalse(row['verified'])
                self.assertEqual(row['unconfirmed_writes'][0]['command'], {'client': 'ab' * 16, 'sequence': 9, 'target': None})
                [resolved] = row['ambiguity_resolution']
                self.assertEqual((resolved['identity'], resolved['resolution']), ('ambiguous.0.3', expected))
                self.assertEqual(resolved['command']['sequence'], 9)
                self.assertEqual(row['resolved_history_verified'], expected != 'unresolved')
                self.assertEqual(len(row['resolved_history_mismatches']), expected == 'unresolved')

    def test_unconfirmed_history_write_is_checked_against_its_resolution(self):
        clock, database, writes = [100.0], {}, []
        class Store:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, body):
                if operation == 'read':
                    return database.get((body['entity'], body['key']))
                writes.append(copy.deepcopy(body))
                clock[0] += .3
                database[body['entity'], body['key']] = body['value']
                if len(writes) == 2:
                    raise Unconfirmed('HTTP 503: deadline', {'client': 'cd' * 16, 'sequence': 2, 'target': None})
                return True
        settled = {'settled': True, 'divergent': [], 'observations': voters()}
        with (patch('primitive_load.Client', Store), patch('primitive_load.await_convergence', return_value=settled),
              patch('primitive_load.time.monotonic', side_effect=lambda: clock[0]), patch('primitive_load.time.sleep')):
            row = history_window(['a', 'b', 'c'], 'secret', 'sql', 4, 'hist', 1, 1, admin=['x', 'y', 'z'])
        self.assertEqual([(item['identity'], item['resolution'], item['command']['sequence'])
                          for item in row['ambiguity_resolution']], [('hist.0.2', 'committed', 2)])
        # The committed write is linearizable; the request failure still disqualifies the window.
        self.assertTrue(row['history_verified'])
        self.assertFalse(row['verified'])
        self.assertIn('request failures retained', row['verification_error'])

    def test_failed_reply_keeps_the_ambiguous_command_identity(self):
        class Response:
            status = 503
            def read(self, _): return b'{"outcome":"unknown","command":{"client":"ef","sequence":4,"target":null},"error":"lost"}'
        class Connection:
            def __init__(self, *_, **__): pass
            def request(self, *_): pass
            def getresponse(self): return Response()
            def close(self): pass
        with patch('primitive_load.http.client.HTTPConnection', Connection):
            with self.assertRaises(Unconfirmed) as caught:
                Client(['a'], 'token').request(0, 'write', {})
        self.assertEqual(caught.exception.command, {'client': 'ef', 'sequence': 4, 'target': None})


class HistoryRowValidationTests(unittest.TestCase):
    args = SimpleNamespace(repetitions=1, concurrency=[1], warmup=3, seconds=3)

    def test_controller_rechecks_the_raw_history(self):
        validate_rows(rows('kv'), 'kv', self.args, 24)
        for mutation in ['stale', 'foreign-register', 'identity', 'unverified', 'accounting']:
            value = rows('kv')
            history = value[-1]
            if mutation == 'stale':
                history['operations'].append(write_op('fixture.history.0.2', 40, 50, key='fixture.history.0'))
                history['operations'][-1]['entity'] = 0
                history['operations'].append(read_op('fixture.history.0.1', 60, 70, worker=0, key='fixture.history.0'))
                history.update(successful_requests=4, attempts=4, success_latency_us=[1, 2, 3, 4],
                               success_latency=latency_summary([1, 2, 3, 4]), requests_per_second=4 / 3)
            elif mutation == 'foreign-register':
                history['operations'][1]['key'] = 'fixture.history.7'
            elif mutation == 'identity':
                history['operations'][0]['identity'] = 'fixture.history.0.5'
            elif mutation == 'unverified':
                history['history_verified'] = False
            else:
                history['attempts'] = 3
            reason = 'not linearizable' if mutation == 'stale' else ''
            with self.subTest(mutation=mutation), self.assertRaisesRegex(ValueError, reason):
                validate_rows(value, 'kv', self.args, 24)


class ContinueAfterFailureTests(unittest.TestCase):
    """A diagnostic run measures every window after a failure; the load still fails."""
    def matrix(self, continue_after_failure):
        import primitive_load
        calls = []
        class Ready:
            def __init__(self, *_): pass
            def close(self): pass
            def request(self, node, operation, body): return {'family': 'cell', 'entities': 4}
        def window(hosts, token, family, entities, prefix, phase, concurrency, seconds, admin=None, metrics=False):
            calls.append((concurrency, phase))
            return {'phase': phase, 'concurrency': concurrency, 'verified': (concurrency, phase) != (16, 'write')}
        def alarms(hosts, token, entities, prefix, concurrency):
            calls.append((concurrency, 'alarm'))
            return {'phase': 'alarm', 'concurrency': concurrency, 'verified': True}
        args = SimpleNamespace(family='cell', entities=4, seconds=1, warmup=1, repetitions=1, hosts=['a', 'b', 'c'],
                               admin_hosts=None, concurrency=[16, 4], case='diagnostic',
                               continue_after_failure=continue_after_failure, raft_write_metrics=False)
        with (patch('primitive_load.Client', Ready), patch('primitive_load.window', window),
              patch('primitive_load.alarm_batch', alarms), patch('primitive_load.parallel'),
              patch('primitive_load.Path') as config, patch('builtins.print')):
            config.return_value.read_text.return_value = 'token\n'
            return primitive_load.run(args), calls

    def test_failed_window_stops_the_qualifying_matrix(self):
        status, calls = self.matrix(False)
        self.assertEqual(status, 1)
        self.assertEqual(calls, [(16, 'warmup'), (16, 'write')])

    def test_diagnostic_run_keeps_measuring_but_still_fails(self):
        status, calls = self.matrix(True)
        self.assertEqual(status, 1)
        self.assertEqual(calls, [(16, phase) for phase in ('warmup', 'write', 'read', 'alarm')]
                         + [(4, phase) for phase in ('warmup', 'write', 'read', 'alarm')])


if __name__ == '__main__':
    unittest.main()
