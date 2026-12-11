import unittest

from research.archive_inventory import plan


class ArchiveInventoryTests(unittest.TestCase):
    def entries(self):
        return [dict(path=f'runs/run/raw/{feed}.jsonl',bytes=n,sha256='a'*64)
                for feed,n in [('level3',100),('trades',10)]]

    def test_total_estimate_charges_inputs_outputs_workspace_and_checkpoints(self):
        report=plan(self.entries(),revision='b'*40,workspace_bytes=50,disk_budget_bytes=280,
                    reserve_bytes=20,checkpoint_allowance_bytes=30)
        self.assertEqual(report['raw_bytes'],110)
        self.assertEqual(report['jobs'][0]['naive_staging_estimate_bytes'],300)
        self.assertFalse(report['jobs'][0]['fits_declared_working_budget'])
        self.assertEqual(report['acceptance'],'inventory_and_feasibility_only_not_whole_archive_conversion')

    def test_missing_hash_feed_or_duplicate_refuses_plan(self):
        for entries in [self.entries()[:1],self.entries()+self.entries(),
                        [dict(e,sha256=None) for e in self.entries()]]:
            with self.assertRaises(ValueError):
                plan(entries,revision='b'*40,workspace_bytes=50,disk_budget_bytes=280,
                     reserve_bytes=20,checkpoint_allowance_bytes=30)


if __name__ == '__main__':unittest.main()
