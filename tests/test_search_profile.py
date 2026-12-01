"""
The demand profile of the synthetic test, `search-profile-v1`.

The profile is the single source of the search and ingestion demand. These
tests pin its numbers to `SYNTHETIC-TEST-ARCHITECTURE.md` (sections 5.1, 5.2 and
6.1), and check that the numbers agree with each other, so a change to one
value cannot drift away from the others unnoticed.
"""
import copy

import pytest
import yaml

from src import search_profile
from src.search_profile import ProfileError, SearchProfile, check_profile, load_profile, mean_read_bytes


@pytest.fixture(scope="module")
def profile():
    return load_profile()


def _broken(profile, mutate):
    data = copy.deepcopy(profile.data)
    mutate(data)
    return check_profile(SearchProfile(profile.name, data))


# ---- the numbers of the architecture document --------------------------------

def test_the_search_demand_is_the_one_of_section_5_1(profile):
    ten, hundred = profile.tier("10TB")["search"], profile.tier("100TB")["search"]
    assert (ten["base_get_rate"], hundred["base_get_rate"]) == (2600, 25000)
    assert (ten["average_get_rate"], hundred["average_get_rate"]) == (2900, 28000)
    assert (ten["average_read_mb_s"], hundred["average_read_mb_s"]) == (220, 2700)
    assert (ten["burst_read_mb_s"], hundred["burst_read_mb_s"]) == (3180, 7420)
    assert (ten["peak_get_rate"], hundred["peak_get_rate"]) == (9000, 40000)
    assert (profile.tier("10TB")["fan_out_target"], profile.tier("100TB")["fan_out_target"]) == (70, 650)
    assert profile.tier("10TB")["searchers"] == {"count": 3, "vcpus": 16}
    assert profile.tier("100TB")["searchers"] == {"count": 7, "vcpus": 64}


def test_the_ingestion_demand_is_the_one_of_section_5_2(profile):
    ten, hundred = profile.tier("10TB")["ingestion"], profile.tier("100TB")["ingestion"]
    assert (ten["indexer_put_rate"], hundred["indexer_put_rate"]) == (1.3, 12.5)
    assert (ten["merge_get_rate"], hundred["merge_get_rate"]) == (1.3, 13.5)
    assert (ten["merge_put_rate"], hundred["merge_put_rate"]) == (0.13, 1.3)
    assert (ten["total_write_mb_s"], hundred["total_write_mb_s"]) == (130, 1310)
    assert (ten["peak_ratio"], hundred["peak_ratio"]) == (3.5, 2)
    for tier in (ten, hundred):
        assert tier["indexer_put_bytes"] == 24_000_000
        assert tier["merge_get_bytes"] == 75_000_000
        assert tier["merge_put_bytes"] == 800_000_000
        assert tier["peak_minutes"] == 15


def test_the_read_mix_is_the_one_of_section_5_1(profile):
    reads = profile.data["reads"]
    assert (reads["small_bytes"], reads["large_bytes"]) == (28_000, 1_000_000)
    assert (reads["base_large_share"], reads["burst_large_share"]) == (0.01, 0.50)
    assert reads["searched_share"] == 0.60 and reads["gets_per_searched_split"] == 9
    # About 38 KB per base GET, about 0.5 MB per burst GET, about 100 KB overall.
    assert mean_read_bytes(reads, reads["base_large_share"]) == pytest.approx(38_000, rel=0.02)
    assert mean_read_bytes(reads, reads["burst_large_share"]) == pytest.approx(520_000, rel=0.05)
    assert mean_read_bytes(reads, reads["overall_large_share"]) == pytest.approx(100_000, rel=0.05)
    weights = {f["name"]: f["weight"] for f in profile.data["families"]}
    assert weights == {"single_term_lookup": 0.5, "multi_term_phrase": 0.3, "timestamp_range_aggregation": 0.2}


def test_the_constants_are_the_ones_of_the_boundaries(profile):
    c = profile.constants
    assert c["safety_margin"] == 1.25 and c["link_payload_mb_s"] == 1060
    assert c["compression"] == 4.8 and c["retention_days"] == 3
    assert c["calibration_tolerance"] == 0.20 and c["consistency_deadline_s"] == 30
    assert c["multipart_threshold_bytes"] == 128 * 1024**2
    assert profile.data["ingestion_space"]["max_delete_wait_s"] == 300


def test_each_burst_is_the_searcher_count_times_the_link_payload(profile):
    for tier in ("10TB", "100TB"):
        t = profile.tier(tier)
        assert t["search"]["burst_read_mb_s"] == t["searchers"]["count"] * profile.constants["link_payload_mb_s"]


# ---- the data sets ----------------------------------------------------------

def test_the_search_data_set_is_about_4_5_tb_over_64_prefixes(profile):
    layout = profile.data["search_dataset"]
    assert layout["objects"] == 17_600 and layout["prefixes"] == 64
    assert profile.search_dataset_bytes == pytest.approx(4.5e12, rel=0.02)
    assert layout["object_bytes"] >= profile.constants["multipart_threshold_bytes"]


def test_the_whole_test_never_stores_more_than_5_tb(profile):
    assert profile.ingestion_space_bytes <= 500_000_000_000
    assert profile.storage_bytes <= 5_000_000_000_000


def test_the_logical_data_set_is_the_size_of_the_tier(profile):
    # Raw volume / compression x 3 days: about 6 TB and 63 TB, in splits of 4 GB.
    assert profile.logical_bytes("10TB") == pytest.approx(6.25e12, rel=0.01)
    assert profile.logical_bytes("100TB") == pytest.approx(62.5e12, rel=0.01)
    assert profile.logical_splits("10TB") == pytest.approx(1_600, rel=0.05)
    assert profile.logical_splits("100TB") == pytest.approx(16_000, rel=0.05)


# ---- the profile agrees with itself -----------------------------------------

def test_the_shipped_profile_has_no_problems(profile):
    assert check_profile(profile) == []


def test_a_search_data_set_over_the_limit_is_refused(profile):
    problems = _broken(profile, lambda d: d["search_dataset"].update(objects=20_000))
    assert any("above the limit" in p for p in problems)


def test_a_rate_that_does_not_match_its_bandwidth_is_refused(profile):
    problems = _broken(profile, lambda d: d["tiers"]["100TB"]["ingestion"].update(merge_get_rate=20))
    assert any("merge read bandwidth" in p for p in problems), problems
    problems = _broken(profile, lambda d: d["tiers"]["10TB"]["search"].update(base_get_rate=5000))
    assert any("base read bandwidth" in p for p in problems), problems


def test_a_burst_above_the_searcher_network_is_refused(profile):
    problems = _broken(profile, lambda d: d["tiers"]["10TB"]["search"].update(burst_read_mb_s=5000))
    assert any("burst read bandwidth" in p for p in problems), problems


def test_a_fan_out_that_does_not_give_the_get_rate_is_refused(profile):
    problems = _broken(profile, lambda d: d["tiers"]["10TB"].update(fan_out_target=200))
    assert any("average GET rate" in p for p in problems), problems


def test_a_merge_put_below_the_multipart_threshold_is_refused(profile):
    def shrink(d):
        d["tiers"]["10TB"]["ingestion"].update(merge_put_bytes=50_000_000, merge_write_mb_s=6.5)
    assert any("multipart threshold" in p for p in _broken(profile, shrink))


def test_ingestion_objects_that_outlive_the_limit_are_refused(profile):
    problems = _broken(profile, lambda d: d["ingestion_space"].update(object_ttl_s=400))
    assert any("deleted within" in p for p in problems)


def test_a_peak_that_does_not_fit_the_space_is_refused(profile):
    problems = _broken(profile, lambda d: d["ingestion_space"].update(read_pool_bytes=480_000_000_000))
    assert any("ingestion peak" in p for p in problems), problems


def test_weights_that_do_not_add_up_are_refused(profile):
    assert any("family weights" in p for p in _broken(profile, lambda d: d["families"][0].update(weight=0.9)))
    assert any("bucket weights" in p for p in _broken(profile, lambda d: d["windows"]["buckets"][0].update(weight=0.9)))


def test_a_missing_profile_and_a_missing_tier_say_what_is_wrong(profile):
    with pytest.raises(ProfileError, match="does not exist"):
        load_profile("search-profile-v9")
    with pytest.raises(ProfileError, match="no tier '1PB'"):
        profile.tier("1PB")


def test_a_profile_that_disagrees_with_itself_cannot_be_loaded(tmp_path, profile):
    data = copy.deepcopy(profile.data)
    data["search_dataset"]["objects"] = 30_000
    (tmp_path / "search-profile-bad.yaml").write_text(yaml.safe_dump(data))
    with pytest.raises(ProfileError, match="disagrees with itself"):
        load_profile("search-profile-bad", directory=tmp_path)


# ---- the engine section ------------------------------------------------------

def test_the_engine_section_holds_the_tier_and_the_common_values(profile):
    section = profile.engine_profile("100TB")
    assert section["tier"] == "100TB" and section["fan_out_target"] == 650
    assert section["logical_splits"] == 15_625 and section["retention_s"] == 3 * 86400
    assert section["ingestion"]["indexer_put_rate"] == 12.5
    assert section["dataset"]["objects"] == 17_600
    assert section["reads"]["base_large_share"] == 0.01
    assert "10TB" not in str(section["search"]), "only the chosen tier goes to the engine"


def test_the_engine_section_is_a_copy(profile):
    profile.engine_profile("10TB")["reads"]["small_bytes"] = 1
    assert profile.data["reads"]["small_bytes"] == 28_000


def test_the_profile_holds_aggregated_numbers_only():
    """Decision 8: no workload name, and no raw queries or values."""
    text = (search_profile.PROFILE_DIR / "search-profile-v1.yaml").read_text().lower()
    assert "yahoo" not in text
    for word in ("query_text", "select ", "hostname", "customer"):
        assert word not in text
