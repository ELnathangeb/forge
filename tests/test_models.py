from uuid import UUID

from src.forge.models import Job, JobStatus, Priority


def test_job_default_id_is_uuid():
    job = Job()
    parsed_id = UUID(job.id)

    assert str(parsed_id) == job.id


def test_job_default_status_is_pending():
    job = Job()

    assert job.status == JobStatus.PENDING


def test_job_priority_defaults_to_normal():
    job = Job()

    assert job.priority == Priority.NORMAL