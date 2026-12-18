# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import random

import pytest
from llama_index.core.schema import TextNode

from graphrag_toolkit.lexical_graph.indexing.extract.job_cutter import JobCutter, cut_jobs


def make_chunks(n, start=0):
    return [TextNode(text=f'c-{i}', id_=f'c-{i:06d}') for i in range(start, start + n)]


def sizes(jobs):
    return [len(job) for job in jobs]


def ids(jobs):
    return [[node.node_id for node in job] for job in jobs]


def groups_of(chunks, group_sizes):
    position = 0
    for size in group_sizes:
        yield chunks[position:position + size]
        position += size
    yield chunks[position:]


class TestConstruction:
    @pytest.mark.parametrize('kwargs', [
        {'num_workers': 0, 'max_batch_size': 100},
        {'num_workers': 1, 'max_batch_size': 0},
        {'num_workers': 1, 'max_batch_size': 100, 'min_batch_size': 0},
    ])
    def test_invalid_arguments_raise(self, kwargs):
        with pytest.raises(ValueError):
            JobCutter(**kwargs)

    def test_job_size_is_held_below_the_hard_limit(self):
        cutter = JobCutter(num_workers=1, max_batch_size=1000, min_batch_size=100, hard_limit=1050)

        assert cutter.max_batch_size == 951


class TestCutting:
    def test_nothing_in_nothing_out(self):
        assert list(cut_jobs([], num_workers=2, max_batch_size=1000)) == []
        assert list(cut_jobs([[]], num_workers=2, max_batch_size=1000)) == []

    def test_fewer_than_the_minimum_is_one_small_job(self):
        jobs = list(cut_jobs([make_chunks(60)], num_workers=3, max_batch_size=1000))

        assert sizes(jobs) == [60]

    def test_a_short_run_splits_evenly_over_workers(self):
        jobs = list(cut_jobs([make_chunks(450)], num_workers=3, max_batch_size=1000))

        assert sizes(jobs) == [150, 150, 150]

    def test_a_short_run_uses_fewer_workers_than_it_has_when_jobs_would_fall_below_the_minimum(self):
        jobs = list(cut_jobs([make_chunks(250)], num_workers=3, max_batch_size=1000))

        assert sizes(jobs) == [125, 125]

    def test_full_jobs_are_cut_off_the_front(self):
        jobs = list(cut_jobs([make_chunks(2500)], num_workers=2, max_batch_size=1000))

        assert sizes(jobs) == [1000, 1000, 250, 250]

    def test_a_tail_that_would_be_under_the_minimum_is_merged_into_the_last_job(self):
        # 1050 chunks: cutting 1000 would leave 50, so nothing is cut early.
        jobs = list(cut_jobs([make_chunks(1050)], num_workers=1, max_batch_size=1000))

        assert sizes(jobs) == [1050]

    def test_cut_happens_as_soon_as_the_remainder_is_safe(self):
        cutter = JobCutter(num_workers=2, max_batch_size=1000)

        assert cutter.add(make_chunks(1099)) == []
        assert cutter.pending() == 1099

        jobs = cutter.add(make_chunks(1, start=1099))

        assert sizes(jobs) == [1000]
        assert cutter.pending() == 100

    def test_every_job_is_within_the_bedrock_bounds(self):
        for total in (100, 999, 1000, 1099, 1100, 1199, 2099, 2100, 5432):
            jobs = list(cut_jobs([make_chunks(total)], num_workers=3, max_batch_size=1000))

            assert sum(sizes(jobs)) == total
            assert all(100 <= size <= 1099 for size in sizes(jobs)), (total, sizes(jobs))

    def test_chunks_keep_their_order_and_none_repeat(self):
        chunks = make_chunks(3333)
        jobs = list(cut_jobs([chunks], num_workers=4, max_batch_size=1000))

        assert [n.node_id for job in jobs for n in job] == [n.node_id for n in chunks]

    def test_finish_empties_the_cutter(self):
        cutter = JobCutter(num_workers=2, max_batch_size=1000)
        cutter.add(make_chunks(300))

        assert sizes(cutter.finish()) == [150, 150]
        assert cutter.finish() == []
        assert cutter.pending() == 0


class TestStableCut:
    @pytest.mark.parametrize('total', [0, 7, 99, 100, 1099, 1100, 3050, 4321])
    def test_same_cut_whatever_the_feed_group_sizes(self, total):
        chunks = make_chunks(total)
        expected = ids(cut_jobs([chunks], num_workers=3, max_batch_size=1000))
        rng = random.Random(total)

        for _ in range(20):
            group_sizes = [rng.randint(0, 900) for _ in range(rng.randint(0, 12))]
            cut = ids(cut_jobs(groups_of(chunks, group_sizes), num_workers=3, max_batch_size=1000))

            assert cut == expected

    def test_same_cut_on_repeat(self):
        chunks = make_chunks(2345)

        assert ids(cut_jobs([chunks], 3, 1000)) == ids(cut_jobs([chunks], 3, 1000))

    def test_jobs_are_taken_lazily(self):
        consumed = []

        def feed():
            for start in range(0, 3000, 500):
                consumed.append(start)
                yield make_chunks(500, start=start)

        jobs = cut_jobs(feed(), num_workers=2, max_batch_size=1000)
        first = next(jobs)

        assert len(first) == 1000
        assert consumed == [0, 500, 1000]


class TestBoundaries:
    MAX = 250

    @pytest.mark.parametrize('num_workers', [1, 2, 4])
    @pytest.mark.parametrize('total', [
        99, 100, 101, 199, 200, 201,
        MAX - 1, MAX, MAX + 1, MAX + 99, MAX + 100, MAX + 101,
        2 * MAX + 99, 2 * MAX + 100, 2 * MAX + 199, 2 * MAX + 200,
    ])
    def test_every_boundary_cuts_whole_jobs_inside_the_bedrock_bounds(self, total, num_workers):
        chunks = make_chunks(total)
        jobs = list(cut_jobs([chunks], num_workers=num_workers, max_batch_size=self.MAX))

        assert [n.node_id for job in jobs for n in job] == [n.node_id for n in chunks]
        assert all(len(job) <= self.MAX + 99 for job in jobs)
        assert all(len(job) >= 100 for job in jobs) or total < 100

    def test_below_the_minimum_is_one_job_of_what_there_is(self):
        assert sizes(cut_jobs([make_chunks(99)], num_workers=4, max_batch_size=self.MAX)) == [99]

    @pytest.mark.parametrize('total, expected', [
        (100, [100]),
        (101, [101]),
        (350, [250, 100]),
        (349, [117, 116, 116]),
        (500, [250, 125, 125]),
        (600, [250, 250, 100]),
    ])
    def test_sizes_at_the_boundaries(self, total, expected):
        jobs = cut_jobs([make_chunks(total)], num_workers=4, max_batch_size=self.MAX)

        assert sizes(jobs) == expected

    @pytest.mark.parametrize('seed', range(40))
    def test_random_runs_keep_every_chunk_once_in_bounds_and_cut_the_same_whatever_the_feed(self, seed):
        rng = random.Random(seed)
        max_batch_size = rng.randint(100, 700)
        num_workers = rng.randint(1, 6)
        total = rng.randint(0, 3000)
        chunks = make_chunks(total)

        def cut(group_sizes):
            return list(cut_jobs(groups_of(chunks, group_sizes), num_workers, max_batch_size))

        reference = cut([])
        shuffled = cut([rng.randint(0, 400) for _ in range(rng.randint(0, 15))])

        assert ids(shuffled) == ids(reference)
        assert [i for job in ids(reference) for i in job] == [n.node_id for n in chunks]
        if total >= 100:
            assert all(100 <= len(job) <= max_batch_size + 99 for job in reference)
        else:
            assert sizes(reference) == ([total] if total else [])
