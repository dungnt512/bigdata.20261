"""Small reference implementation used as a correctness oracle, not a distributed ETL."""
import re


def oa_id(value, entity):
    if value is None:
        return None
    match = re.fullmatch(r"(?:https://openalex\.org/)?" + entity + r"([1-9][0-9]*)", str(value))
    return entity + match[1] if match else None


def normalize_work(record):
    work_id = oa_id(record.get("id"), "W")
    if work_id is None:
        raise ValueError("Invalid work ID")
    location = record.get("primary_location") or {}
    source = location.get("source") or {}
    oa = record.get("open_access") or {}
    primary = record.get("primary_topic") or {}
    work = dict(work_id=work_id, publication_year=record.get("publication_year"),
                title=record.get("title"), cited_by_count=record.get("cited_by_count"),
                is_oa=oa.get("is_oa"), source_id=oa_id(source.get("id"), "S"),
                primary_topic_id=oa_id(primary.get("id"), "T"))
    authors, affiliations, topics, references = set(), set(), set(), set()
    for authorship in record.get("authorships") or []:
        author_id = oa_id((authorship.get("author") or {}).get("id"), "A")
        if author_id is None:
            continue
        authors.add((work_id, author_id))
        for institution in authorship.get("institutions") or []:
            institution_id = oa_id(institution.get("id"), "I")
            if institution_id:
                affiliations.add((work_id, author_id, institution_id))
    for topic in record.get("topics") or []:
        topic_id = oa_id(topic.get("id"), "T")
        if topic_id:
            topics.add((work_id, topic_id))
    for value in record.get("referenced_works") or []:
        reference_id = oa_id(value, "W")
        if reference_id:
            references.add((work_id, reference_id))
    return work, sorted(authors), sorted(affiliations), sorted(topics), sorted(references)
