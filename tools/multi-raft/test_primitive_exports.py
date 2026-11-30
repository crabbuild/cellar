# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Synthetic rustdoc documents exercise the compiled-export walk and its refusals."""

from bisect import insort
import copy
import json
import unittest

import primitive_coverage as coverage
import primitive_exports as exports


def item(name, kind, body, visibility="public"):
    return {"name": name, "visibility": visibility, "inner": {kind: body}}


def module(name, children, visibility="public"):
    return item(name, "module", {"is_crate": False, "items": children, "is_stripped": False}, visibility)


def struct(name, impls=(), fields=()):
    return item(name, "struct", {"kind": {"plain": {"fields": list(fields), "has_stripped_fields": False}},
                                 "generics": {}, "impls": list(impls)})


def impl(members, trait=None):
    return item(None, "impl", {"trait": trait, "items": list(members), "is_synthetic": False,
                               "blanket_impl": None}, "default")


def function(name, visibility="public"):
    return item(name, "function", {}, visibility)


def use(name, target, source, glob=False):
    return item(None, "use", {"name": name, "id": target, "source": source, "is_glob": glob})


def document(index, root, paths=None):
    return {"root": root, "index": {str(ident): value for ident, value in index.items()},
            "paths": {str(ident): value for ident, value in (paths or {}).items()}, "format_version": 60}


def cellar():
    return document({
        1: module("cellar", [2]),
        2: module("sdk", [10, 20, 11, 12, 13, 14, 15]),
        10: use("app", 3, "crate::app", glob=True),
        11: use("Renamed", 30, "crate::app::Inner"),
        12: use("Error", 900, "cellar_native::sql::Error"),
        13: use("json", 901, "cellar_native::json"),
        14: use("UrlPattern", 902, "urlpattern::UrlPattern"),
        15: module("verification", [17, 16]),
        16: struct("Hidden"),
        17: use("Handle", 20, "crate::sdk::Handle"),
        # The explicit Handle shadows the glob-imported app::Handle.
        20: struct("Handle", impls=[21, 24]),
        21: impl([22, 23]),
        22: function("read"),
        23: function("write"),
        24: impl([25], trait={"path": "Debug"}),
        25: function("fmt", "default"),
        3: module("app", [31, 30, 36, 37, 39], "crate"),
        30: struct("Inner", impls=[32], fields=[34, 35]),
        31: struct("Handle"),
        32: impl([33]),
        33: function("get"),
        34: item("value", "struct_field", {}),
        35: item("secret", "struct_field", {}, "default"),
        36: function("helper"),
        37: item("Mode", "enum", {"generics": {}, "variants": [38], "impls": []}),
        38: item("Fast", "variant", {}),
        39: function("internal", "crate"),
    }, 1, {
        900: {"crate_id": 5, "path": ["cellar_native", "sql", "Error"], "kind": "struct"},
        901: {"crate_id": 5, "path": ["cellar_native", "json"], "kind": "module"},
        902: {"crate_id": 7, "path": ["urlpattern", "UrlPattern"], "kind": "struct"},
    })


def native():
    return document({
        1: module("cellar_native", [2, 4]),
        2: module("sql", [10]),
        4: module("json", []),
        10: struct("Error", impls=[11]),
        11: impl([12]),
        12: function("new"),
    }, 1, {
        10: {"crate_id": 0, "path": ["cellar_native", "sql", "Error"], "kind": "struct"},
        4: {"crate_id": 0, "path": ["cellar_native", "json"], "kind": "module"},
    })


class SurfaceTests(unittest.TestCase):
    def setUp(self):
        self.paths = exports.surface([cellar(), native()])

    def test_surface_follows_globs_renames_and_external_types(self):
        self.assertEqual(set(self.paths), {
            "cellar::sdk", "cellar::sdk::Handle", "cellar::sdk::Handle::read", "cellar::sdk::Handle::write",
            "cellar::sdk::Renamed", "cellar::sdk::Renamed::get", "cellar::sdk::Renamed.value",
            "cellar::sdk::Inner", "cellar::sdk::Inner::get", "cellar::sdk::Inner.value",
            "cellar::sdk::helper", "cellar::sdk::Mode", "cellar::sdk::Mode::Fast",
            "cellar::sdk::Error", "cellar::sdk::Error::new", "cellar::sdk::json", "cellar::sdk::UrlPattern",
            "cellar::sdk::verification", "cellar::sdk::verification::Hidden",
            "cellar::sdk::verification::Handle", "cellar::sdk::verification::Handle::read",
            "cellar::sdk::verification::Handle::write",
        })
        self.assertEqual(self.paths["cellar::sdk::Handle"], ("struct", "cellar:20"))
        self.assertEqual(self.paths["cellar::sdk::Inner"], self.paths["cellar::sdk::Renamed"])
        self.assertEqual(self.paths["cellar::sdk::Error::new"], ("method", "cellar_native:12"))
        self.assertEqual(self.paths["cellar::sdk::json"], ("external_module", "cellar_native::json"))
        self.assertEqual(self.paths["cellar::sdk::UrlPattern"], ("external_struct", "urlpattern::UrlPattern"))
        self.assertEqual(self.paths["cellar::sdk::Renamed.value"][0], "field")

    def test_a_missing_external_crate_document_is_an_opaque_leaf_only_for_modules(self):
        with self.assertRaisesRegex(exports.SurfaceError, "Missing cellar_native::sql::Error"):
            broken = native()
            del broken["paths"]["10"]
            exports.surface([cellar(), broken])
        paths = exports.surface([cellar()])
        self.assertEqual(paths["cellar::sdk::Error"], ("external_struct", "cellar_native::sql::Error"))
        self.assertNotIn("cellar::sdk::Error::new", paths)

    def test_ambiguous_paths_refuse(self):
        doc = cellar()
        doc["index"]["2"]["inner"]["module"]["items"].append(40)
        doc["index"]["40"] = function("Handle")
        with self.assertRaisesRegex(exports.SurfaceError, "Ambiguous export path: cellar::sdk::Handle"):
            exports.surface([doc, native()])


class ClassifyTests(unittest.TestCase):
    def setUp(self):
        self.paths = exports.surface([cellar(), native()])
        self.classes = {
            "namespace": ["cellar::sdk", "cellar::sdk::json"],
            "value": ["cellar::sdk::Error", "cellar::sdk::Mode", "cellar::sdk::Renamed", "cellar::sdk::UrlPattern"],
            "codec": ["cellar::sdk::helper"],
            "verification": ["cellar::sdk::verification"],
        }
        self.entries = {"cellar::sdk::Handle": "handle", "cellar::sdk::Handle::read": "handle",
                        "cellar::sdk::Handle::write": "handle"}

    def classify(self, entries=None, classes=None):
        return exports.classify(self.paths, self.entries if entries is None else entries,
                                self.classes if classes is None else classes)

    def test_complete_classification(self):
        result, problems = self.classify()
        self.assertEqual(problems, {})
        self.assertEqual(result[self.paths["cellar::sdk::Inner::get"][1]], "value")
        self.assertEqual(result[self.paths["cellar::sdk::verification::Hidden"][1]], "verification")
        self.assertEqual(result[self.paths["cellar::sdk::Handle"][1]], "operation")
        self.assertEqual(result[self.paths["cellar::sdk::Mode::Fast"][1]], "value")

    def test_handle_members_never_inherit_their_owner_class(self):
        entries = {"cellar::sdk::Handle::read": "handle"}
        classes = copy.deepcopy(self.classes)
        classes["host"] = ["cellar::sdk::Handle"]
        _, problems = self.classify(entries, classes)
        self.assertEqual(problems, {"unclassified": ["cellar::sdk::Handle::write"]})
        classes["host"].append("cellar::sdk::Handle::write")
        self.assertEqual(self.classify(entries, classes)[1], {})
        _, problems = self.classify({"cellar::sdk::Handle": "handle"}, self.classes)
        self.assertEqual(problems, {"unclassified": ["cellar::sdk::Handle::read", "cellar::sdk::Handle::write"]})

    def test_a_subtree_class_needs_every_path_inside_it(self):
        entries = {}
        _, problems = self.classify(entries)
        self.assertEqual(problems["unclassified"], ["cellar::sdk::Handle", "cellar::sdk::Handle::read",
                                                    "cellar::sdk::Handle::write"])

    def test_fabricated_stale_conflicting_and_misused_classes_refuse(self):
        entries = {**self.entries, "cellar::sdk::Handle::delete": "handle"}
        self.assertEqual(self.classify(entries)[1], {"fabricated": ["cellar::sdk::Handle::delete"]})
        for change, problem in (
                (lambda c: c["value"].append("cellar::sdk::Gone"), "stale"),
                (lambda c: c["host"].append("cellar::sdk::Inner"), "conflicting"),
                (lambda c: c["host"].append("cellar::sdk::verification::Handle"), "operation_listed"),
                (lambda c: c["namespace"].append("cellar::sdk::Mode"), "namespace_kind"),
        ):
            classes = copy.deepcopy(self.classes)
            classes.setdefault("host", [])
            if problem == "namespace_kind":
                classes["value"].remove("cellar::sdk::Mode")
            change(classes)
            self.assertIn(problem, self.classify(classes=classes)[1], problem)
        classes = copy.deepcopy(self.classes)
        classes["namespace"].remove("cellar::sdk::json")
        classes["value"].append("cellar::sdk::json")
        self.assertEqual(self.classify(classes=classes)[1], {"namespace_kind": ["cellar::sdk::json"]})

    def test_pending_exports_only_shrink(self):
        inventory = {"entries": [{"id": "handle", "symbols": sorted(self.entries)}],
                     "surface": {"classes": copy.deepcopy(self.classes), "pending": []}}
        inventory["surface"]["classes"]["codec"].remove("cellar::sdk::helper")
        summary = exports.check([cellar(), native()], inventory)
        self.assertEqual(summary["problems"], {"unclassified": ["cellar::sdk::helper"]})
        inventory["surface"]["pending"] = ["cellar::sdk::helper"]
        summary = exports.check([cellar(), native()], inventory)
        self.assertEqual((summary["problems"], summary["pending"]), ({}, 1))
        inventory["surface"]["classes"]["codec"].append("cellar::sdk::helper")
        summary = exports.check([cellar(), native()], inventory)
        self.assertEqual(summary["problems"], {"stale_pending": ["cellar::sdk::helper"]})
        inventory["surface"]["pending"] = ["cellar::sdk::Removed"]
        summary = exports.check([cellar(), native()], inventory)
        self.assertEqual(summary["problems"], {"stale_pending": ["cellar::sdk::Removed"]})


class InventoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        package = coverage.ROOT / coverage.PACKAGE
        cls.contracts = {name: (package / name).read_bytes() for name in coverage.CONTRACTS}
        cls.cases = coverage.cg17_cases(coverage.ROOT)

    def load(self, change):
        inventory = json.loads(self.contracts["primitive-inventory.json"])
        change(inventory)
        contracts = {**self.contracts, "primitive-inventory.json": json.dumps(inventory).encode()}
        return coverage.load_contracts(contracts, self.cases)

    def test_checked_in_surface_is_valid(self):
        inventory = self.load(lambda inventory: None)
        self.assertEqual(set(inventory["surface"]["classes"]) - set(exports.CLASSES), set())
        self.assertEqual(set(exports.CLASSES), set(coverage.EXPORT_CLASSES))

    def test_surface_structure_refuses(self):
        def first(inventory):
            return next(iter(inventory["surface"]["classes"].values()))

        for change, message in (
                (lambda inventory: inventory.update(status="reviewed"), "cannot leave SDK exports pending"),
                (lambda inventory: inventory["surface"]["classes"].update(other=[]), "Unknown SDK export class"),
                (lambda inventory: first(inventory).reverse(), "Invalid SDK export list"),
                (lambda inventory: first(inventory).append("crate::elsewhere"), "Invalid SDK export list"),
                (lambda inventory: insort(inventory["surface"]["pending"], first(inventory)[0]),
                 "SDK export listed twice"),
                (lambda inventory: inventory["surface"]["classes"]["value"].append(
                    "cellar::sdk::sql::Error::new") or inventory["surface"]["classes"]["value"].sort(),
                 "Inventoried operation also classified"),
                (lambda inventory: inventory["surface"].pop("pending"), "Invalid SDK export surface fields"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(coverage.CoverageError, message):
                self.load(change)


if __name__ == "__main__":
    unittest.main()
