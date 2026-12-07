"""Continuation tests at the saved-evidence boundary; never start a database."""
from contextlib import ExitStack
import csv
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
import resume
from resume_evidence import ENV_FAILURE, accepted_paths, calibration_value, classify, digest, read, steps
from experiment import schedule
from database import write_json


def fixture_attempt(output, job, *, failure=None, elapsed=5.0, operations=64):
    slot='{backend}-{orders}-{clients}-{workload}-r{repeat}'.format(**job)
    (output/'runs').mkdir(parents=True,exist_ok=True)
    fields=['run_id','client_id','sequence','phase','latency_ms','status','error','order_id']
    def samples(count,phase):
        return [dict(run_id=slot,client_id=i%job['clients'],sequence=i,phase=phase,
                     latency_ms=1,status='ok',error='',order_id='') for i in range(count)]
    rows=samples(operations,'measured')
    with (output/'runs'/f'{slot}.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
    write_json(output/'warmups'/f'{slot}.json',{'samples':samples(32,'warmup')})
    count=job['orders']+(operations+32 if job['workload']=='insert' else 0)
    meta={**job,'run_id':slot,'phase':'measured','operations':operations,'warmup_operations':32,
          'samples_file':slot+'.csv','status':'failed' if failure else 'complete',
          'controlled':True,'environment_ok':not failure,'generator_cpu_ok':True,
          'generator_cpu_ratio':.1,'elapsed_seconds':elapsed,'swap_pages_per_second':100 if failure else 0,
          'resources':[{'docker_stats_available':True,'load':[1], 'cpu_count':10,'background_cpu_percent':0}]*2,
          'validation':{'ok':not failure,'invariants':{k:0 for k in ['orders_without_customer','items_without_order','items_without_product','empty_orders']},
              'original_fingerprint_equal':True,'committed_orders_equal':True,'read_responses_equal':True,
              'final_orders':count,'final_items':count*2}}
    if failure: meta['failure']=failure
    write_json(output/'runs'/f'{slot}.json',meta)
    return meta


def fixture_experiment(output, count=132, fail_last=False):
    write_json(output/'configuration.json',{'fixture':True})
    write_json(output/'schedule.json',schedule())
    calibration={}
    for order in [9600,96000]:
        for backend in ['postgres','citus']:
            write_json(output/'preparation'/f'prepare-{backend}-{order}.json',{'fixture':True})
        for workload in ['insert','recent','aggregate']:
            calibration[f'{order}/{workload}']=calibration_value({'elapsed_seconds':5},{'elapsed_seconds':5},workload)
    # Only keys whose pair is completed are written, just as the original CLI.
    plan=steps(output)
    for index,step in enumerate(plan[:count]):
        dest=output/'calibration' if step['kind']=='calibration' else output
        result=fixture_attempt(dest,step['job'],failure=ENV_FAILURE if fail_last and index==count-1 else None)
        if step['kind']=='measured' and result['status']=='complete':
            result['configuration_id']=resume.configuration_id(output)
            write_json(dest/'runs'/(step['slot']+'.json'),result)
    keys={f"{s['job']['orders']}/{s['job']['workload']}" for s in plan[:count] if s['kind']=='measured'}
    # Complete calibration pairs can also precede the first measured series.
    for order in [9600,96000]:
        for workload in ['insert','recent','aggregate']:
            slots=[s for s in plan[:count] if s['kind']=='calibration' and s['job']['orders']==order and s['job']['workload']==workload]
            if len(slots)==2 and not (fail_last and slots[-1]==plan[count-1]): keys.add(f'{order}/{workload}')
    write_json(output/'calibration.json',{k:v for k,v in calibration.items() if k in keys})


class ResumeTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.output=Path(self.temp.name).resolve()
    def tearDown(self): self.temp.cleanup()

    def test_original_prefix_and_failed_attempt_are_preserved_when_retrying(self):
        fixture_experiment(self.output,fail_last=True)
        original={str(p.relative_to(self.output)):p.read_bytes() for p in self.output.rglob('*') if p.is_file()}
        calls=[]
        def fake_run(**kwargs):
            calls.append(kwargs)
            job={k:kwargs[k] for k in ['backend','orders','clients','workload','repeat']}
            failure=ENV_FAILURE if len(calls)==1 else None
            result=fixture_attempt(kwargs['output'],job,failure=failure,elapsed=20,operations=kwargs['operations'])
            if failure: raise RuntimeError('Background load or swap disturbed measurement; raw evidence retained')
            return result
        with ExitStack() as stack:
            for name in ['current_sources_match','ensure_prepared','activate','await_quiet']:
                stack.enter_context(patch.object(resume,name))
            stack.enter_context(patch.object(resume,'run',side_effect=fake_run))
            resume.continue_matrix(self.output)
        paths,rejected=accepted_paths(self.output)
        self.assertEqual(len(paths),120);self.assertEqual(len(rejected),2)
        self.assertEqual(len(calls),2)
        self.assertEqual(calls[0]['operations'],calls[1]['operations'])
        self.assertEqual(calls[0]['repeat'],calls[1]['repeat'])
        self.assertEqual(read(paths[-1])['elapsed_seconds'],20)
        for name,data in original.items(): self.assertEqual((self.output/name).read_bytes(),data,name)
        with patch.object(resume,'current_sources_match'),patch.object(resume,'run') as run:
            resume.continue_matrix(self.output)
            run.assert_not_called()

    def test_changed_configuration_or_attempt_cannot_resume(self):
        fixture_experiment(self.output,count=8,fail_last=True)
        resume.import_existing(self.output)
        first=self.output/'runs'/f"{steps(self.output)[6]['slot']}.csv"
        first.write_text(first.read_text().replace(',1,ok,',',2,ok,',1))
        with self.assertRaisesRegex(ValueError,'evidence changed'): accepted_paths(self.output,False)

    def test_unknown_sql_generator_or_partial_errors_are_not_retryable(self):
        fixture_experiment(self.output,count=1)
        step=steps(self.output)[0];path=self.output/'calibration'/'runs'/(step['slot']+'.json')
        for change in [dict(failure='RuntimeError: SQL broke',status='failed'),dict(generator_cpu_ok=False),dict(samples_file='missing.csv')]:
            with self.subTest(change=change):
                result=fixture_attempt(self.output/'calibration',step['job'])
                result.update(change);write_json(path,result)
                with self.assertRaises(ValueError):classify(self.output,path,step['job'],64)

    def test_partial_calibration_uses_first_accepted_probe_and_freezes_count(self):
        fixture_experiment(self.output,count=1)
        manifest=resume.import_existing(self.output)
        first_path=self.output/'calibration'/'runs'/(steps(self.output)[0]['slot']+'.json')
        before=first_path.read_bytes()
        second=steps(self.output)[1]
        meta=fixture_attempt(self.output/'attempts'/'probe',second['job'],elapsed=2)
        path=self.output/'attempts'/'probe'/'runs'/(second['slot']+'.json')
        manifest['attempts'].append(resume.make_record(self.output,second,path,1,64))
        resume.save(self.output,manifest);resume.finish_calibrations(self.output,manifest)
        self.assertEqual(manifest['calibration']['9600/insert']['operations'],160)
        self.assertEqual(first_path.read_bytes(),before)
        accepted_paths(self.output,False)
        manifest['calibration']['9600/insert']['operations']=192;resume.save(self.output,manifest)
        with self.assertRaises(ValueError):accepted_paths(self.output,False)

    def test_later_fast_result_cannot_replace_first_valid_result(self):
        fixture_experiment(self.output,count=1)
        manifest=resume.import_existing(self.output)
        manifest['attempts'].append(dict(manifest['attempts'][0],attempt=2))
        resume.save(self.output,manifest)
        with self.assertRaisesRegex(ValueError,'schedule order'):accepted_paths(self.output,False)

    def test_source_check_ignores_mount_order_but_rejects_changed_limits(self):
        config={'containers':[{'name':'fixture','memory_bytes':1024,'mounts':[
            {'destination':'/a','name':'a'}, {'destination':'/b','name':'b'}]}]}
        write_json(self.output/'configuration.json',config)
        actual=json.loads(json.dumps(config));actual['containers'][0]['mounts'].reverse()
        with patch.object(resume,'config_evidence',return_value=actual):
            resume.current_sources_match(self.output)
            actual['containers'][0]['memory_bytes']=2048
            with self.assertRaises(ValueError):resume.current_sources_match(self.output)

    def test_exclusive_lease_rejects_second_writer(self):
        with resume.exclusive(self.output):
            with self.assertRaisesRegex(ValueError,'Another continuation'):
                with resume.exclusive(self.output): pass

    def test_saved_result_before_checkpoint_is_reconciled_once(self):
        fixture_experiment(self.output,count=1)
        manifest=resume.import_existing(self.output)
        second=steps(self.output)[1]
        dest=self.output/'attempts'/'pending';fixture_attempt(dest,second['job'])
        path=dest/'runs'/(second['slot']+'.json')
        manifest['attempts'].append({**second,'attempt':1,'path':str(path.relative_to(self.output)),'state':'started','intent_utc':'fixture'})
        resume.save(self.output,manifest)
        resume.reconcile(self.output,manifest);resume.reconcile(self.output,manifest)
        self.assertEqual(sum(r['state']=='accepted' for r in manifest['attempts']),2)
        resume.finish_calibrations(self.output,manifest);accepted_paths(self.output,False)

if __name__=='__main__':unittest.main()
