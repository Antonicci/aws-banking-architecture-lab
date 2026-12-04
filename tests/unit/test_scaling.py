from src.scaling.model import desired_tasks

def test_scaling():
    assert desired_tasks(0) == 1
    assert desired_tasks(500) == 10
    assert desired_tasks(10000) == 20
