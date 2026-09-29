import pytest
from scripts.onprem.run_browser_ue_acceptance import main, validate_submission

DESIRED=dict(embb=13,urllc=13,mmtc=12,v2x=12)

def test_actual_async_api_202_contract():
    assert validate_submission(202,DESIRED,DESIRED,{'generation':4},3)==4

@pytest.mark.parametrize('status,counts,generation',[(200,DESIRED,4),(409,DESIRED,4),(202,dict(embb=50,urllc=0,mmtc=0,v2x=0),4),(202,DESIRED,3),(202,DESIRED,True)])
def test_invalid_submission_cannot_start_observation(status,counts,generation):
    with pytest.raises(RuntimeError): validate_submission(status,counts,DESIRED,{'generation':generation},3)

@pytest.mark.parametrize('args',[
    ['--ui-url','http://example.com'],['--api-url','https://127.0.0.1'],
    ['--timeout','0'],['--execute','--resume-generation','4'],
    ['--set-zero','--execute'],['--set-zero','--resume-generation','4'],
])
def test_unsafe_arguments_rejected_before_browser_or_output(args,tmp_path):
    target=tmp_path/'result'
    with pytest.raises(SystemExit):main(['--output',str(target),*args])
    assert not target.exists()
