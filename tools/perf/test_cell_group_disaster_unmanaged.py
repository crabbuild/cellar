# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Unmanaged CG-13 driver logic that needs no voter process."""
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cell_group_disaster as disaster
import cell_group_disaster_driver as driver
import cell_group_disaster_unmanaged as unmanaged
from test_cell_group_disaster import EXECUTABLE, settings, small


class Voters:
    """Scripted control replies; `None` raises a refused connection."""

    def __init__(self, replies):
        self.replies, self.calls = replies, []

    def call(self, slot, action, timeout=None):
        self.calls.append((slot, action['action']))
        reply = self.replies[action['action']]
        if callable(reply):
            reply = reply(slot)
        if reply is None:
            raise unmanaged.Unavailable('refused')
        return reply


GROUP = unmanaged.source_history(1)


def status(leader_member):
    return 200, {'groups': [{'history': GROUP, 'ready': True, 'leader': leader_member}]}


class Backend(unittest.TestCase):
    def backend(self, command):
        voters = Voters({'status': status(13), 'command': command})
        return unmanaged.Backend(voters, {'Counter:c00001': GROUP}, {GROUP: [1, 2, 3]}), voters

    def write(self, backend):
        return backend.write('Counter:c00001', driver.new_identity())

    def test_members_map_to_slots_across_groups_and_generations(self):
        backend, voters = self.backend((200, {'value': 1, 'version': 2, 'durability': 's3', 'minimum_s3': True,
                                              'history': GROUP, 'token': 't'}))
        self.assertEqual(self.write(backend)['value'], 1)
        # Member 13 is slot 2 of group 1 (1 + slot + 10 * group).
        self.assertEqual(voters.calls[-1], (2, 'command'))
        self.assertEqual(unmanaged.Backend(Voters({'status': status(113)}), {}, {GROUP: [1, 2, 3]}).leader(GROUP), 2)

    def test_definite_refusals_ambiguity_and_unknown_failures_are_distinct(self):
        for reply, expected in [((503, {'error': 'NotLeader { leader: Some(2) }'}), driver.Refused),
                                ((503, {'error': 'Overloaded'}), driver.Refused),
                                ((503, {'error': 'DeadlineExceeded'}), driver.Ambiguous),
                                ((401, {'error': 'unauthorized'}), RuntimeError)]:
            with self.subTest(reply=reply):
                backend, _ = self.backend(reply)
                with self.assertRaises(expected):
                    self.write(backend)

    def test_unreachable_leader_is_a_refusal_and_is_forgotten(self):
        backend, _ = self.backend(None)
        with self.assertRaises(driver.Refused):
            self.write(backend)
        self.assertEqual(backend.leaders, {})

    def test_a_downgraded_minimum_is_an_error_not_an_acknowledgement(self):
        backend, _ = self.backend((200, {'value': 1, 'version': 2, 'durability': 's3', 'minimum_s3': False,
                                         'history': GROUP, 'token': 't'}))
        with self.assertRaisesRegex(ValueError, 'downgraded'):
            self.write(backend)

    def test_old_tokens_are_refused_only_by_wrong_history(self):
        voters = Voters({'status': status(13), 'query': (503, {'error': 'WrongHistory'})})
        backend = unmanaged.Backend(voters, {'Counter:c00001': GROUP}, {GROUP: [1, 2, 3]})
        self.assertFalse(backend.probe('Counter:c00001', 'old'))
        voters.replies['query'] = (503, {'error': 'DeadlineExceeded'})
        with self.assertRaisesRegex(ValueError, 'definite refusal'):
            backend.probe('Counter:c00001', 'old')
        voters.replies['query'] = (200, {'value': 3})
        self.assertTrue(backend.probe('Counter:c00001', 'old'))


class Identities(unittest.TestCase):
    def test_source_and_restored_histories_match_the_voter(self):
        # cg13::source_history and restored_history encode group:incarnation bytes.
        self.assertEqual(unmanaged.source_history(2), '32' * 16 + ':' + '42' * 16)
        self.assertEqual(unmanaged.restored_history(0), '60' * 16 + ':' + '68' * 16)

    def test_every_disaster_driver_is_registered(self):
        with patch.dict(disaster.DRIVERS, clear=True):
            disaster.register_drivers()
            self.assertEqual({spec['name'] for spec in disaster.SCENARIOS}, set(disaster.DRIVERS))
            self.assertEqual({run.platform for run in disaster.DRIVERS.values()}, {disaster.PLATFORM})


if __name__ == '__main__':
    unittest.main()


class Model:
    """In-memory voters speaking the cg13 control protocol, for orchestration tests."""

    def __init__(self, groups, children=()):
        self.groups = groups  # history -> {'cells': [...], 'slots': [...], 'generation': n}
        self.children = list(children)  # split children of group 0: (history, cells)
        self.values, self.receipts, self.applied, self.callbacks = {}, {}, {}, {}
        self.running = {}  # (generation, slot) -> True
        self.retired = set()

    def owner(self, generation, cell):
        return next(h for h, row in self.groups.items()
                    if row['generation'] == generation and cell in row['cells'] and h not in self.retired)

    def call(self, generation, slot, action):
        if not self.running.get((generation, slot)):
            raise unmanaged.Unavailable('stopped')
        kind = action['action']
        hosted = [h for h, row in self.groups.items() if row['generation'] == generation and slot in row['slots']]
        if kind == 'status':
            return 200, {'groups': [{'history': h, 'ready': True, 'leader': 1 + self.groups[h]['slots'][0]
                                     + 10 * self.groups[h]['index'] + 100 * generation,
                                     'applied': self.applied.get(h, 1),
                                     # Genesis compacts index 1; checkpoints reclaim more once applied.
                                     'reclaimed': 1 if self.applied.get(h, 1) < 4 else self.applied[h] - 2,
                                     'archived': self.applied.get(h, 1)} for h in hosted],
                         'callbacks': self.callbacks.get((generation, slot), 0),
                         'recovery_peer_received_bytes': 0}
        if kind in ('archive', 'activate', 'install', 'campaign', 'child_quorums', 'activate_children'):
            return 200, {'registered': True, 'activated': True}
        if kind == 'seal':
            return 200, {'sealed': False, 'index': self.applied.get(unmanaged.source_history(0), 1)}
        if kind == 'attach_children':
            parent = self.groups[unmanaged.source_history(0)]
            for offset, (history, cells) in enumerate(self.children):
                self.groups.setdefault(history, {'cells': cells, 'slots': parent['slots'], 'generation': 0,
                                                 'index': len(self.groups) - len(self.children) + offset})
            return 200, {'attached': True}
        if kind == 'retire_parent':
            self.retired.add(unmanaged.source_history(0))
            return 200, {'retired': True}
        if kind == 'hold':
            applied = self.applied.get(action['group'], 1)
            return 200, {'hold': {'group': action['group']}, 'archived': applied, 'applied': applied}
        cell = action['cell']
        history = self.owner(generation, cell)
        if kind == 'enroll':
            self.values[cell] = 0
            self.applied[history] = self.applied.get(history, 1) + 1
            return 200, {'enrolled': True, 'value': 0}
        if kind == 'command':
            identity = (action['client'], action['sequence'])
            if identity not in self.receipts:
                self.values[cell] += 1
                if history in self.retired:
                    return 503, {'error': 'retired source', 'ambiguous': False}
                self.applied[history] = self.applied.get(history, 1) + 1
                self.callbacks[(generation, slot)] = self.callbacks.get((generation, slot), 0) + 1
                self.receipts[identity] = self.values[cell]
            value = self.receipts[identity]
            return 200, {'value': value, 'version': value + 1, 'durability': 's3', 'minimum_s3': True,
                         'history': history, 'token': f'{history}/{cell}/{value}'}
        if action.get('token'):
            if action['token'].startswith(history + '/'):
                return 200, {'value': self.values[cell]}
            return 503, {'error': 'WrongHistory'}
        return 200, {'value': self.values[cell], 'version': self.values[cell] + 1, 'history': history,
                     'token': f'{history}/{cell}/{self.values[cell]}'}


class Platform:
    """A deterministic stand-in for Docker; the scenario cannot tell the difference."""

    name = 'docker'
    endpoint = 'http://rustfs:9000'

    def __init__(self, model, scenario):
        self.model, self.scenario, self.containers, self.volumes = model, scenario, {}, set()

    def host(self, generation, slot):
        return f'10.9.{generation}.{11 + slot}'

    def url(self, slot):
        return f'model://{slot}'

    def start_store(self, config):
        pass

    def volume(self, name):
        self.volumes.add(name)
        return name

    def launch(self, name, volume, config, step):
        container = hashlib.sha256(name.encode()).hexdigest()
        self.containers[container] = (step['generation'], step['slot'], volume)
        self.model.running[(step['generation'], step['slot'])] = True
        return container

    def start(self, container, config, step):
        generation, slot, _ = self.containers[container]
        self.model.running[(generation, slot)] = True

    def stop(self, container):
        generation, slot, _ = self.containers[container]
        self.model.running[(generation, slot)] = False
        self.model.callbacks.pop((generation, slot), None)
        return 0

    def operator(self, config, step, volume=None):
        name = step['input']['step']
        if name == 'plan':
            index = step['input']['group']
            return {'request': bytes([index]).hex(), 'digest': hashlib.sha256(bytes([index])).hexdigest()}
        if name == 'publish':
            index = bytes.fromhex(step['input']['request'])[0]
            source = unmanaged.source_history(index)
            self.model.groups[unmanaged.restored_history(index)] = {
                **self.model.groups[source], 'generation': 1, 'index': index}
        if name == 'split':
            return {'transition': 'aa', 'children': [history for history, _ in self.model.children]}
        return {}

    def memory(self, container):
        return {'memory_peak': 2**30, 'memory_max': 3 * 2**30}

    def fence(self, owner, inventory):
        for container, volume in inventory:
            self.containers.pop(container)
            self.volumes.discard(volume)
        return [{'container_id': c, 'volume': v, 'container_absent': True, 'disk_absent': True} for c, v in inventory]

    def restart_probe(self, container):
        return container in self.containers

    def joined_stop(self, container):
        return {'joined': True, 'exit_code': self.stop(container), 'oom_killed': False}

    def docker(self, *args):
        if args[:3] == ('ps', '-aq', '--no-trunc'):
            return '\n'.join(self.containers)
        return '\n'.join(sorted(self.volumes))

    def close(self, directory):
        pass


class Orchestration(unittest.TestCase):
    def test_stable_unpublished_and_published_flows_produce_verifiable_evidence(self):
        # Four groups, as in the frozen profile, so every slot hosts a replacement.
        profile = small()
        profile.update(cells=16, occupancies=[4], gate_occupancies=[4])
        cohort = disaster.plan(settings('10.246.0.0/20'), profile)[0]
        for publication in ('none', 'unpublished', 'published'):
            with self.subTest(publication=publication), tempfile.TemporaryDirectory() as temporary:
                spec = next(row for row in cohort['scenarios']
                            if row['namespace'] == 'unmanaged' and row['publication'] == publication)
                groups, children = driver.layout(cohort)
                model = Model({unmanaged.source_history(index): {
                    'cells': row['cells'], 'slots': [slot - 1 for slot in row['slots']], 'generation': 0,
                    'index': index} for index, row in enumerate(groups)},
                    [(unmanaged.source_history(len(groups) + offset), row['cells'])
                     for offset, row in enumerate(children)])
                directory = Path(temporary) / 'scenario'
                directory.mkdir()
                context = SimpleNamespace(cohort=cohort, scenario=spec, directory=directory, settings={},
                                          preflight={'build': {'binary_sha256': EXECUTABLE}})
                scenario = unmanaged.Scenario(context, Platform(model, spec))
                for generation, voters in enumerate(scenario.voters):
                    voters.call = lambda slot, action, timeout=None, generation=generation: \
                        model.call(generation, slot, action)
                with patch.object(unmanaged, 'sign', lambda key, payload: payload + bytes(64)):
                    scenario.run()
                metrics = disaster.verify_scenario(directory, cohort, spec, EXECUTABLE)
                self.assertEqual({name: metrics[name] for name in disaster.SUMMED},
                                 dict.fromkeys(disaster.SUMMED, 0))
                self.assertEqual(metrics['restored_cells'], cohort['cells'])
                record = json.loads((directory / 'evidence.json').read_text())
                self.assertEqual(record['transition'] is None, publication == 'none')
                if publication == 'published':
                    self.assertTrue(record['transition']['published'])
                    # The children replace the retired parent among the restored sources.
                    self.assertNotIn(unmanaged.source_history(0),
                                     {row['source'] for row in record['restore']['histories']})
                launches = [row for row in record['authority'] if row['event'] == 'launch']
                self.assertEqual(sorted(row['node'] for row in launches if row['generation'] == 1), [1, 2, 3, 4, 5])
