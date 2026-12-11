from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

from recover_archive_job import serial_api,rate_limit_delay


class RecoveryTests(unittest.TestCase):
    def test_nested_rate_limit_and_excessive_wait(self):
        error=RuntimeError('wrapped');cause=RuntimeError('rate limit')
        cause.response=SimpleNamespace(status_code=429,headers={'Retry-After':'90'})
        error.__cause__=cause;self.assertEqual(rate_limit_delay(error),90)
        cause.response.headers['Retry-After']='900'
        with self.assertRaises(ValueError):rate_limit_delay(error)
        cause.response.status_code=403;self.assertIsNone(rate_limit_delay(error))

    def test_serial_retry_is_bounded_and_charges_extra_payload(self):
        class Fake:
            def __init__(self,token):self.calls=0;self.threads=[]
            def create_commit(self,*,num_threads=5):self.threads.append(num_threads)
            def upload_folder(self,**kwargs):
                self.calls+=1;self.create_commit(num_threads=5)
                if self.calls==1:
                    error=RuntimeError('429');error.response=SimpleNamespace(status_code=429,headers={'Retry-After':'1'})
                    raise error
                return 'accepted'
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary);(root/'manifest.json').write_bytes(b'{}');charges=[];waits=[]
            budget=SimpleNamespace(reserve_publication=charges.append,check=lambda:None)
            api=serial_api('unused-test',budget,base=Fake,sleep=waits.append)
            result=api.upload_folder(folder_path=root,path_in_repo='derived/replay/new',allow_patterns=['manifest.json'])
            self.assertEqual(result,'accepted');self.assertEqual(api.threads,[1,1])
            self.assertEqual(charges,[2]);self.assertEqual(waits,[1])

    def test_other_failures_and_second_rate_limit_propagate(self):
        for status in (403,429):
            class Fake:
                def __init__(self,token):self.calls=0
                def create_commit(self,*,num_threads=5):pass
                def upload_folder(self,**kwargs):
                    self.calls+=1;error=RuntimeError('upload failed')
                    error.response=SimpleNamespace(status_code=status,headers={'Retry-After':'1'});raise error
            with tempfile.TemporaryDirectory() as temporary:
                root=Path(temporary);(root/'manifest.json').write_bytes(b'{}')
                api=serial_api('unused-test',SimpleNamespace(reserve_publication=lambda n:None,check=lambda:None),base=Fake,sleep=lambda n:None)
                with self.assertRaises(RuntimeError):api.upload_folder(folder_path=root,path_in_repo='derived/replay/new',allow_patterns=['manifest.json'])
                self.assertEqual(api.calls,2 if status==429 else 1)


if __name__=='__main__':unittest.main()
