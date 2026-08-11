"""Execution-only acceleration for the long BSRISK embedding validation cell."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate as jm


def test_bsrisk_dataloader_validation_batch_is_doubled_only_in_exec_copy():
    saved = """dataloader = torch.utils.data.DataLoader(
    dataset,
    collate_fn=collate_fn,
    num_workers=1,
    batch_size=16
)"""
    executed = jm._apply_validation_performance_overrides(saved)
    assert "batch_size=32" in executed
    assert "batch_size=16" in saved


def test_bsrisk_inference_logging_is_throttled():
    saved = '''with torch.no_grad():
    for idx, batch in enumerate(dataloader):
        print(idx)
        outputs.append(output_data.cpu().numpy())
        dids.append(batch["decision_id"])'''
    executed = jm._apply_validation_performance_overrides(saved)
    assert "if idx % 100 == 0:" in executed
    assert "        print(idx)" in saved


def test_unrelated_dataloader_is_unchanged():
    source = "dataloader = DataLoader(dataset, batch_size=16)"
    assert jm._apply_validation_performance_overrides(source) == source
