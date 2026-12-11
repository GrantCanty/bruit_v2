import copy
import unittest

from research.prediction_baselines import fit_return,predict_return,fit_moves,predict_moves,return_scores,move_scores,block_improvement


def rows(count=60):
    result=[]
    for i in range(count):
        x=(i%3)-1;y=x/1000
        result.append(dict(id=str(i),eligible=True,decision_ns=i*10,epoch='fixture',continuity_id=1,
            features=[1.0,float(x),float(x),0.0,1.0,0.0],labels={'10':dict(valid=True,end_ns=i*10+10,
                log_return=y,move='up' if x>0 else 'down' if x<0 else 'neutral')}))
    return result


class PredictionBaselineTests(unittest.TestCase):
    def test_training_transform_is_unchanged_by_future_feature_perturbations(self):
        data=rows();model=fit_return(data[:30],10,kind='ridge',penalty=1)
        original=copy.deepcopy(model)
        data[-1]['features'][1]=1000000
        predict_return(model,data[-1]['features'])
        self.assertEqual(model,original)
        self.assertEqual(model['means'][1],0)
        self.assertLess(return_scores(data[:30],[predict_return(model,r['features']) for r in data[:30]],10)['mse'],1e-8)

    def test_probability_baseline_uses_training_only_and_scores_proper_probabilities(self):
        data=rows();model=fit_moves(data[:30],10,kind='imbalance_bins')
        ps=[predict_moves(model,r['features']) for r in data[30:]]
        score=move_scores(data[30:],ps,10)
        self.assertEqual(score['accuracy'],1)
        self.assertLess(score['brier'],.1)
        with self.assertRaises(ValueError):move_scores(data[30:],[[0,0,1]]*30,10)

    def test_censoring_and_temporal_blocks_are_not_treated_as_iid_ticks(self):
        data=rows(60);baseline=[0.0]*60;candidate=[r['labels']['10']['log_return'] for r in data]
        result=block_improvement(data,baseline,candidate,10,step_ns=10,block_ns=30,repetitions=100)
        self.assertEqual(result['complete_blocks'],20)
        self.assertGreater(result['interval_95'][0],0)
        small=block_improvement(data[:30],baseline[:30],candidate[:30],10,step_ns=10,block_ns=30,repetitions=100)
        self.assertEqual(small['status'],'insufficient_temporal_blocks')
        data[0]['labels']['10']['valid']=False
        with self.assertRaises(ValueError):fit_return(data,10)

    def test_nonfinite_targets_and_unordered_training_fail_closed(self):
        data=rows()
        with self.assertRaises(ValueError):fit_return(list(reversed(data)),10)
        data[0]['labels']['10']['log_return']=float('nan')
        with self.assertRaises(ValueError):return_scores(data,[0.0]*len(data),10)
        with self.assertRaises(ValueError):block_improvement(data,[0.0]*len(data),[0.0]*len(data),10,
            step_ns=10,block_ns=30)


if __name__=='__main__':unittest.main()
