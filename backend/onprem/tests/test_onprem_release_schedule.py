"""Production schedule algebra; no native calls or fabricated timing evidence."""
import math
import pytest
from backend.onprem.scenarios.batch_traffic import release_schedule,BatchBlocked


def plan(w,m0,m1,c=30.,t=38.,d=5):
    return release_schedule(wall=w,mono_before=m0,mono_after=m1,
        child_deadline=c,transport_deadline=t,duration=d)


@pytest.mark.parametrize('duration',[5,10])
def test_ready_fractional_boundaries_preserve_original_child(duration):
    ready=30-15-(duration-5)
    for fraction in (0.,.000001,.5,.999999):
        w=100+fraction;e,r=plan(w,ready,ready,d=duration)
        assert type(e) is int and 6<=e-w<7
        assert r<=38 and r+2+duration+2<=30


@pytest.mark.parametrize('duration',[5,10])
def test_redundant_fixed_child_cap_removed_without_extending_lifetime(duration):
    m=14.5-(duration-5);w=100.9
    e,r=plan(w,m,m,d=duration)
    old=min(30-13-(duration-5),m+math.ceil(w)+5-w-2)
    assert r>old and m+e-w+duration+2<30


def test_bracket_earliest_release_latest_completion_mapping():
    e,r=plan(100.5,10,10.7)
    assert r==14.5 and 10.7+e-100.5+5+2<=30
    assert r!=10.7+e-100.5-2


def test_exact_completion_boundary_then_overrun_refusal():
    e,r=plan(100.,17.,17.)
    assert 17+e-100+5+2==30 and r==21
    with pytest.raises(BatchBlocked):plan(100.,17.,17.000001)


@pytest.mark.parametrize('args',[
    (100.,20.,20.,30.,38.,5), (100.,15.,15.,30.,38.,10),
    (100.,10.,10.,30.,10.,5), (100.,10.,15.,30.,38.,5),
    (100.,11.,10.,30.,38.,5), (float('nan'),10.,10.,30.,38.,5),
    (True,10.,10.,30.,38.,5), (100.,10.,10.,30.,38.,True),
    (100.,10.,float('inf'),30.,38.,5), (100.,-1.,0.,30.,38.,5)])
def test_invalid_or_insufficient_original_budget_refuses(args):
    with pytest.raises(BatchBlocked) as exc:plan(*args)
    assert exc.value.code=='batch.receiver_readiness_failed'


def test_transport_deadline_remains_independent():
    assert plan(100.,10.,10.,t=11.)[1]==11.


def test_exhaustive_accepted_schedules_remain_within_original_bounds():
    for d in (5,10):
        for millis in range(1000):
            w=100+millis/1000
            for m in (0.,5.,10.,14.,15.,16.,17.,18.):
                try:e,r=plan(w,m,m+.01,d=d)
                except BatchBlocked:continue
                assert r<=38. and r+2<=m+e-w
                assert m+.01+e-w+d+2<=30.
