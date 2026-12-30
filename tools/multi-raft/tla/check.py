#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Check the bounded cell-group protocols and replay their counterexamples."""

import argparse
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
MODELS = {
    "CellGroupDurability": "CellGroupDurability",
    "Split": "CellGroupTransfer",
    "Merge": "CellGroupTransfer",
    "CellGroupRecovery": "CellGroupRecovery",
    "FrozenRecovery": "CellGroupRecovery",
    "ManagedFrozenRecovery": "CellGroupRecovery",
    "ArchiveCollection": "ArchiveCollection",
    "CursorCollection": "ArchiveCollection",
    "RestartCollection": "ArchiveCollection",
    "ReadAuthority": "ReadAuthority",
    "InvocationSettlement": "InvocationSettlement",
    "PreOwnerSettlement": "InvocationSettlement",
    "BindingReservation": "BindingReservation",
}
MUTATIONS = {
    "BindingReservation": {
        "ArmWithoutReservation": "SequenceRequiresReservation",
        "IgnoreAbortTurn": "AbortReleasesTentativeSequence",
        "StalePrepareTurn": "ReservationUsesCurrentTurn",
        "NewChildIdentity": "AtMostOneBusinessEffect",
        "InterruptWithoutChild": "TerminalAccountsForOriginalChild",
        "AllocateSeparateSeal": "SettlementStaysInBudget",
    },
    "InvocationSettlement": {
        "LateFinal": "UniqueOutcome",
        "InterruptBeforeChild": "TerminalAccountsForChild",
        "NewRetryIdentity": "ChildAppliesOnce",
    },
    "FrozenRecovery": {"FreezeOnlySender": "PublicationUsesCurrentHead"},
    "ManagedFrozenRecovery": {"FreezeOnlySender": "PublicationUsesCurrentHead"},
    "ArchiveCollection": {
        "IgnoreHold": "LiveObjectsSurvive",
        "IgnorePendingParent": "LiveObjectsSurvive",
        "IgnoreWatermark": "LiveObjectsSurvive",
    },
    "CursorCollection": {
        "IgnoreHold": "LiveObjectsSurvive",
        "IgnorePendingParent": "LiveObjectsSurvive",
        "IgnoreWatermark": "LiveObjectsSurvive",
    },
    "ReadAuthority": {
        "IncomingOnly": "ReplyIntersectsQuorums",
        "SkipApplyWait": "ReplyCoversBarrier",
        "GroupVersion": "ReplyMeetsCellMinimum",
        "SkipFinalFence": "ReplyHasAuthority",
        "ReuseAfterWake": "ReplyHasAuthority",
    },
    "CellGroupDurability": {
        "CommitWithoutMajority": "CommittedPrefixHasPersistedMajority",
        "SkipApplyPrefix": "PublishedPrefixIsContiguous",
        "PublishBeforeSync": "PublishedRootsHaveSyncedClosure",
        "AckBeforeApply": "QuorumOutputsHaveExactEffects",
        "ForeignReceipt": "QuorumOutputsHaveExactEffects",
        "UploadIsProof": "S3OutputsHaveRetainedClosure",
        "BorrowArchiveIndex": "S3OutputsHaveRetainedClosure",
        "SkipSiblingDependency": "SelectedArchiveIsComplete",
        "DuplicateRetry": "NoDuplicateEffects",
    },
    "Split": {
        "PartialRouteSwitch": "AtomicRouteSwitch",
        "TransferArchiveOnly": "ReclaimPreservesDependencies",
    },
    "Merge": {
        "StaleWriterIgnoresSeal": "SingleWriter",
        "ActivateBeforePublication": "ActivationFollowsPublication",
        "InstallBeforeSeal": "InstalledChildrenPreserveReceipts",
        "IgnoreReadPin": "ReclaimPreservesDependencies",
    },
    "CellGroupRecovery": {
        "OmitOldLineage": "PublicationRequiresPermanentFence",
        "IgnoreLaunchAuthority": "PublicationRequiresPermanentFence",
        "UseParentAfterPublication": "PublicationUsesSelectedSide",
        "IgnoreLateArchive": "RecoveryPreservesS3",
        "ReuseIncarnation": "ReplacementUsesFreshIdentity",
        "ReleaseBeforeActivation": "ServingNeedsFreshActivation",
    },
}
WITNESSES = {
    "BindingReservation": (
        "ReservationLossUnreachable", "BusinessLossUnreachable",
        "ReceiptBudgetSealUnreachable", "ClientBudgetSealUnreachable",
        "ByteBudgetSealUnreachable", "AbortRaceUnreachable",
    ),
    "InvocationSettlement": ("FinalRaceUnreachable", "RetryCompletesUnreachable"),
    "FrozenRecovery": ("FrozenRaceUnreachable", "ChildrenRecoveryUnreachable"),
    "ManagedFrozenRecovery": ("FrozenRaceUnreachable", "AdvancedCutUnreachable"),
    "ArchiveCollection": ("HeldPrefixDrainedUnreachable", "ContinuedListingUnreachable"),
    "CursorCollection": ("HeldPrefixDrainedUnreachable",),
    "ReadAuthority": ("JointReadUnreachable", "ConcurrentWriteUnreachable"),
    "CellGroupDurability": ("EndToEndUnreachable", "SecondGroupIndependentUnreachable"),
    "Split": ("EndToEndUnreachable",),
    "Merge": ("EndToEndUnreachable",),
    "CellGroupRecovery": (
        "ParentsRecoveryUnreachable",
        "ChildrenRecoveryUnreachable",
        "LateArchiveUnreachable",
    ),
}


# Keep each previous policy as a regression control.
HISTORICAL = {
    "LateArchiveProgress": ("CellGroupRecovery", "temporal", "EveryLockedRecoveryServes"),
    "LateArchiveCAS": ("CellGroupRecovery", "invariant", "PublicationUsesCurrentHead"),
    # Before the receipt owner, nothing settled an abandoned parent.
    "UnfinishedParent": ("PreOwnerSettlement", "temporal", "AbandonedInvocationSettles"),
    # Rereading only the first page starves behind a protected prefix.
    "StarvedCollection": ("RestartCollection", "temporal", "GarbageDrains"),
}


# These counterexamples use the current-policy models.
GAPS = {}


def run(output, jar, model, case=None, *, fault=None, invariant=None, temporal=None):
    config = (HERE / f"{model}.cfg").read_text()
    if invariant or temporal:
        # Check just the named oracle so an earlier unrelated violation cannot
        # satisfy a counterexample case. Each base model runs first.
        config = config.split("\nINVARIANT\n", 1)[0]
        if invariant:
            config = config.replace("SPECIFICATION FairSpec", "SPECIFICATION Spec")
            config += f"\nINVARIANT {invariant}\n"
        else:
            config += f"\nPROPERTY {temporal}\n"
    if fault:
        config = config.replace('Fault = "None"', f'Fault = "{fault}"')

    work = output / (f"{model}-{case}" if case else model)
    work.mkdir()
    module = MODELS[model]
    shutil.copyfile(HERE / f"{module}.tla", work / f"{module}.tla")
    (work / "Model.cfg").write_text(config)
    result = subprocess.run(
        [
            "java", "-XX:+UseParallelGC", "-Xmx1024m", "-cp", str(jar), "tlc2.TLC",
            "-workers", "2", "-fp", "0", "-seed", "1",
            "-config", "Model.cfg", f"{module}.tla",
        ],
        cwd=work, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    (work / "tlc.log").write_text(result.stdout)
    if invariant:
        passed = result.returncode == 12 and f"Invariant {invariant} is violated." in result.stdout
        detail = f"counterexample to {invariant}"
    elif temporal:
        passed = result.returncode == 13 and "Temporal properties were violated." in result.stdout
        detail = f"counterexample to {temporal}"
    else:
        stats = re.search(r"^[0-9,]+ states generated, ([0-9,]+) distinct states found, "
                          r"0 states left on queue\.$", result.stdout, re.M)
        passed = (
            result.returncode == 0 and stats is not None
            and "Model checking completed. No error has been found." in result.stdout
        )
        detail = f"{stats[1]} distinct states" if stats else "no complete state count"
    if invariant or temporal:
        passed = passed and "State 1:" in result.stdout
    if not passed:
        raise SystemExit(f"{work.name}: unexpected TLC result ({result.returncode})\n{result.stdout}")
    label = "CHECK"
    if case in GAPS:
        label = "OPEN GAP"
    elif case in HISTORICAL:
        label = "HISTORICAL"
    elif fault:
        label = "MUTATION"
    elif invariant:
        label = "WITNESS"
    print(f"{label} {work.name}: {detail}", flush=True)


def check(output, jar):
    for model in MODELS:
        run(output, jar, model)
        for fault, invariant in MUTATIONS.get(model, {}).items():
            run(output, jar, model, fault, fault=fault, invariant=invariant)
        for invariant in WITNESSES.get(model, ()):
            run(output, jar, model, invariant, invariant=invariant)
    for case, (model, kind, property_name) in (HISTORICAL | GAPS).items():
        run(output, jar, model, case, **{kind: property_name})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path, help="path to tla2tools.jar")
    parser.add_argument("--output", type=Path, help="new directory for configs and TLC logs")
    parser.add_argument("--strict", action="store_true", help="fail also on reproduced open gaps")
    args = parser.parse_args()
    if not args.jar.is_file():
        parser.error(f"missing TLC jar: {args.jar}")
    if shutil.which("java") is None:
        parser.error("java is required")
    jar = args.jar.resolve()

    if args.output:
        if args.output.exists():
            parser.error(f"output directory already exists: {args.output}")
        args.output.mkdir(parents=True)
        check(args.output, jar)
    else:
        with tempfile.TemporaryDirectory(prefix="cellule-tlc-") as output:
            check(Path(output), jar)

    if args.strict and GAPS:
        raise SystemExit(f"{len(GAPS)} open design gaps reproduced")


if __name__ == "__main__":
    main()
