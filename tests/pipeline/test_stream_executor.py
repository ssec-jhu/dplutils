from collections import defaultdict, deque

import pandas as pd
import pytest
from test_suite import PipelineExecutorTestSuite

from dplutils.pipeline import PipelineTask
from dplutils.pipeline.stream import LocalSerialExecutor, StreamBatch, StreamTask, deque_num_merge


class TestStreamingExecutorDefault(PipelineExecutorTestSuite):
    executor = LocalSerialExecutor


def test_stream_task_wrapper():
    st = StreamTask(PipelineTask("task_name", lambda x: 1))
    assert st.name == "task_name"
    assert hash(st)  # ensure it is hashable
    assert st.total_pending() == 0
    st.data_in.append(1)
    st.pending.append(1)
    st.split_pending.append(1)
    assert st.total_pending() == 3


def test_stream_exhausted_indicator_considers_splits(dummy_steps):
    pl = LocalSerialExecutor(dummy_steps)
    a_task = pl.stream_graph.task_map["task2"]
    assert pl.task_exhausted(a_task)
    a_task.split_pending.append(1)
    assert not pl.task_exhausted(a_task)


@pytest.mark.parametrize("max_batches", [1, 10, None])
def test_stream_executor_generator_override(max_batches):
    st = PipelineTask("task_name", lambda x: x)

    def generator():
        n = 12
        for i in range(n):
            yield pd.DataFrame({"customgen": [i]})

    pl = LocalSerialExecutor([st], max_batches=max_batches, generator=generator)
    res = list(i.data for i in pl.run())
    expected_rows = max_batches if max_batches else 12
    assert len(res) == expected_rows
    assert pd.concat(res).customgen.to_list() == list(range(expected_rows))


@pytest.mark.parametrize("gen_n", [0, 4])
def test_stream_executor_exhausts_input_when_source_batchsize_larger_than_input(gen_n):
    st = PipelineTask("task_name", lambda x: x, batch_size=10)

    def generator():
        n = gen_n
        for i in range(n):
            yield pd.DataFrame({"customgen": [i]})

    pl = LocalSerialExecutor([st], generator=generator)
    res = [i.data for i in pl.run()]
    if gen_n > 0:
        assert len(res) == 1
        assert len(res[0]) == gen_n
    else:
        # do not submit empty source batches
        assert len(res) == 0


def test_stream_executor_input_batch_size_splits(dummy_steps):
    def generator():
        for i in range(4):
            yield pd.DataFrame({"col": range(2)})

    # sanity check to ensure below test is actually inspect the split action
    pl = LocalSerialExecutor(dummy_steps, generator=generator)
    res = [i.data for i in pl.run()]
    assert len(res) == 4
    # explicitly set batch size so we should call split on each input
    pl = LocalSerialExecutor(dummy_steps, generator=generator).set_config("task1.batch_size", 1)
    res = [i.data for i in pl.run()]
    assert len(res) == 8


def test_stream_splits_limited_by_submittable():
    # splits may be charged the resources of the task they feed, so a queue of
    # oversized batches must not submit more of them than capacity allows, and
    # the un-split remainder must keep its queue ordering
    class MyExec(LocalSerialExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.claimed = 0
            self.splits = 0

        def task_submittable(self, task, rank):
            return self.claimed < 2

        def split_batch_submit(self, task, batch, max_rows):
            self.claimed += 1
            self.splits += 1
            return super().split_batch_submit(task, batch, max_rows)

        def task_submit(self, task, df_list):
            self.claimed += 1
            return super().task_submit(task, df_list)

    source = PipelineTask("source", lambda x: x)
    mid = PipelineTask("mid", lambda x: x, batch_size=2)
    p = MyExec([(source, mid)])
    p.n_sourced = 0
    p.source_exhausted = True
    mid_task = p.stream_graph.task_map["mid"]
    for i in range(5):
        df = pd.DataFrame({"id": range(4), "which": i})
        mid_task.data_in.appendleft(StreamBatch(len(df), df))

    p.enqueue_tasks()
    assert p.splits == 2
    # fifo order of what remains is preserved for subsequent passes
    assert [i.data.which[0] for i in reversed(mid_task.data_in)] == [2, 3, 4]


def test_stream_source_round_robin_is_strict():
    # a source that cannot be submitted must block the sources behind it,
    # otherwise one with a smaller request would take all the capacity
    class MyExec(LocalSerialExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.counts = defaultdict(int)
            self.blocked = "big"

        def task_submit(self, task, data):
            self.counts[task.name] += 1
            return super().task_submit(task, data)

        def task_submittable(self, t, rank):
            return t.name != self.blocked

    big = PipelineTask("big", lambda x: x)
    small = PipelineTask("small", lambda x: x)
    sink = PipelineTask("sink", lambda x: x)
    p = MyExec([(big, sink), (small, sink)], max_batches=4)
    p.n_sourced = 0
    p.source_exhausted = False
    p.source_generator = p.generator_fun()
    p.enqueue_tasks()
    # the blocked source sorts first (neither has been submitted), so the other
    # must not run ahead of it
    assert p.counts["big"] == p.counts["small"] == 0
    p.blocked = None
    p.enqueue_tasks()
    assert p.counts["big"] > 0 and p.counts["small"] > 0


def test_stream_source_with_pending_split_holds_rotation():
    # a source still waiting on a split from a previous pass must neither be
    # fed again nor let the sources behind it get ahead
    one = PipelineTask("one", lambda x: x, batch_size=1)
    two = PipelineTask("two", lambda x: x)
    sink = PipelineTask("sink", lambda x: x)
    p = LocalSerialExecutor([(one, sink), (two, sink)], max_batches=10)
    p.n_sourced = 0
    p.source_exhausted = False
    p.source_generator = p.generator_fun()
    p.stream_graph.task_map["one"].split_pending.append("in flight")

    p.enqueue_tasks()
    assert p.n_sourced == 0  # nothing fed from the generator
    assert all(i.counter == 0 for i in p.stream_graph)  # and nothing submitted


@pytest.mark.parametrize("rows_per_input", [1, 10])
def test_stream_source_cadence_follows_batch_size(rows_per_input):
    # sources with differing batch size should submit in inverse proportion to
    # it, and interleave as they go rather than one lagging the other
    class MyExec(LocalSerialExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.submissions = []

        def task_submit(self, task, data):
            if task in self.graph.source_tasks:
                self.submissions.append(task.name)
            return super().task_submit(task, data)

    def generator():
        for i in range(20):
            yield pd.DataFrame({"run_id": ["r"] * rows_per_input, "id": range(rows_per_input)})

    one = PipelineTask("one", lambda x: x, batch_size=1)
    ten = PipelineTask("ten", lambda x: x, batch_size=10)
    sink = PipelineTask("sink", lambda x: x)
    p = MyExec([(one, sink), (ten, sink)], max_batches=20, generator=generator)
    list(p.run())

    n_rows = 20 * rows_per_input
    assert p.submissions.count("one") == n_rows  # one row at a time
    assert p.submissions.count("ten") == n_rows / 10  # ten at a time
    # the larger batch must not lag: at most its own batch worth of the smaller
    # one goes by between its submissions
    runs = "".join("ot"[i == "ten"] for i in p.submissions).split("t")
    assert max(len(i) for i in runs) <= 10


def test_stream_submission_ordering_evaluation_priority():
    # tracking class adds counts and a parallel submission which allows us to
    # locally test that the re-prioritization during submission is working. If
    # so, we should expect terminal tasks having even numbers of calls and being
    # preferred (as opposed to submitting n parallel all to one task, or
    # submitting some to upstream tasks).
    class MyExec(LocalSerialExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.counts = defaultdict(int)
            self.parallel_submissions = 4
            self.n_parallel = 0

        def task_submit(self, task, data):
            self.counts[task.name] += 1
            self.n_parallel += 1
            return super().task_submit(task, data)

        def task_submittable(self, t, rank):
            if t in self.graph.source_tasks:
                return True
            return self.n_parallel < self.parallel_submissions

        def poll_tasks(self, pending):
            self.n_parallel = 0

    a = PipelineTask("a", lambda x: x, batch_size=16)
    b = a("b", batch_size=1)
    (c, d, e) = (b("c"), b("d"), b("e"))
    # graph with multiple terminals. The large input batch size ensures we have
    # work to submit in parallel to exercise the re sorting logic.
    p = MyExec([(a, b), (b, c), (c, d), (c, e)], max_batches=16)
    p_run = p.run()
    _ = [next(p_run) for _ in range(4)]  # pop number based on parallel submissions
    assert p.counts["d"] == p.counts["e"] == 2  # terminals should have even counts
    assert p.counts["b"] == p.counts["c"] == 4  # only just enough to submit 4
    _ = [next(p_run) for _ in range(4)]
    assert p.counts["d"] == p.counts["e"] == 4  # we finish the 4 batch size
    assert p.counts["b"] == p.counts["c"] == 4  # but do no more upstream work
    _ = [next(p_run) for _ in range(4)]
    assert p.counts["d"] == p.counts["e"] == 6  # need to get more work, as above
    assert p.counts["b"] == p.counts["c"] == 8  # more upstream for that work


def make_queue(lengths):
    # data_in is consumed with pop(), so the fifo order of the queue is the
    # reverse of insertion order - build it as the executor would
    queue = deque()
    for i in lengths:
        queue.appendleft(StreamBatch(i, f"df-{i}"))
    return queue


@pytest.mark.parametrize(
    "lengths,batch_size,expected",
    [
        # with no batch size, submit one batch at a time, if any
        ([], None, 0),
        ([2, 2], None, 1),
        # nothing to do until we have at least a full batch worth of rows
        ([], 3, 0),
        ([1, 1], 3, 0),
        # exact fills, whether from one batch or several
        ([3], 3, 1),
        ([1, 2], 3, 2),
        ([1, 1, 1, 2], 3, 3),
        # merging the next batch would overrun, so stop short of it even though
        # that means submitting fewer rows than the batch size
        ([2, 2], 3, 1),
        ([1, 3], 3, 1),
        ([1, 1, 3], 3, 2),
        # a leading batch that is itself oversized can only be submitted (it is
        # expected to have been split before getting here), never held back
        ([5], 3, 1),
        ([5, 1], 3, 1),
        ([1, 1, 1, 5], 3, 3),
    ],
)
def test_deque_num_merge(lengths, batch_size, expected):
    assert deque_num_merge(make_queue(lengths), batch_size) == expected


@pytest.mark.parametrize("lengths", [[2, 2], [1, 3], [2, 2, 2], [1, 1, 3], [3, 3]])
def test_deque_num_merge_does_not_exceed_batch_size(lengths):
    # for any queue of batches that are individually within the batch size, the
    # merge must never add up to more than the batch size
    batch_size = max(lengths)
    num = deque_num_merge(make_queue(lengths), batch_size)
    assert sum(lengths[:num]) <= batch_size


@pytest.mark.parametrize("rows_per_input,batch_size", [(2, 3), (4, 3), (3, 2), (1, 2), (5, 5)])
def test_stream_executor_submissions_do_not_exceed_batch_size(rows_per_input, batch_size):
    # end to end check that no task is handed more rows than its batch size,
    # including when inputs don't evenly divide into it and when the remainder
    # of a split is left at the head of the queue
    class MyExec(LocalSerialExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.lengths = defaultdict(list)

        def task_submit(self, task, df_list):
            self.lengths[task.name].append(sum(len(i) for i in df_list))
            return super().task_submit(task, df_list)

    def generator():
        for i in range(6):
            yield pd.DataFrame({"id": range(rows_per_input)})

    source = PipelineTask("source", lambda x: x)
    mid = PipelineTask("mid", lambda x: x, batch_size=batch_size)
    p = MyExec([(source, mid)], max_batches=6, generator=generator)
    res = [i.data for i in p.run()]

    assert max(p.lengths["mid"]) <= batch_size
    assert sum(p.lengths["mid"]) == 6 * rows_per_input  # and nothing was dropped
    assert sum(len(i) for i in res) == 6 * rows_per_input


@pytest.mark.parametrize("rows_per_input,batch_size", [(2, 3), (4, 3), (3, 2)])
def test_stream_executor_source_submissions_do_not_exceed_batch_size(rows_per_input, batch_size):
    # as above, but for source tasks, whose input queue is filled from the
    # generator up to (and possibly past) the batch size
    class MyExec(LocalSerialExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.lengths = []

        def task_submit(self, task, df_list):
            self.lengths.append(sum(len(i) for i in df_list))
            return super().task_submit(task, df_list)

    def generator():
        for i in range(6):
            yield pd.DataFrame({"id": range(rows_per_input)})

    source = PipelineTask("source", lambda x: x, batch_size=batch_size)
    p = MyExec([source], max_batches=6, generator=generator)
    res = [i.data for i in p.run()]

    assert max(p.lengths) <= batch_size
    assert sum(p.lengths) == 6 * rows_per_input
    assert sum(len(i) for i in res) == 6 * rows_per_input
