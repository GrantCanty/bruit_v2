import unittest
from archive_partitions import estimate,partition


class ArchivePartitionTests(unittest.TestCase):
    def catalogs(self):
        return dict(trades=dict(bytes=10,records=2),level3=dict(bytes=200,records=20,
            generations=[dict(start_byte=i*100,end_byte=(i+1)*100,exchange_min_ns=i*5,
                              exchange_max_ns=i*5+4,first_record=i*10+1,last_record=(i+1)*10) for i in range(2)],
            blocks=[dict(start_byte=i*100,end_byte=(i+1)*100,exchange_min_ns=i*5,exchange_max_ns=i*5+4) for i in range(2)]))

    def test_partition_covers_owned_range_once_and_retains_generation_preroll(self):
        catalogs=self.catalogs();limit=estimate(catalogs,0,5)+32
        self.assertGreater(estimate(catalogs,0,10),limit)
        result=partition(catalogs,dict(start_ns=0,end_ns=10),limit)
        self.assertEqual([(r['start_ns'],r['end_ns']) for r in result],[(0,5),(5,10)])
        self.assertTrue(all(r['estimated_dataset_bytes']<=limit for r in result))
        result=partition(catalogs,dict(start_ns=0,end_ns=None),limit)
        self.assertEqual(result[-1]['end_ns'],None)

    def test_wall_time_split_does_not_hide_unbounded_generation_reconstruction(self):
        catalogs=self.catalogs();catalogs['level3']['generations']=[dict(
            start_byte=0,end_byte=200,exchange_min_ns=0,exchange_max_ns=9,first_record=1,last_record=20)]
        with self.assertRaisesRegex(ValueError,'pre-roll cannot fit'):
            partition(catalogs,dict(start_ns=0,end_ns=None),100)
