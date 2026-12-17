import numpy as np
import pytest
import soundfile

from nullion.artifact_validation import validate_artifact_paths


@pytest.mark.parametrize(("extension", "header"), [("wav", b"RIFF\0\0\0\0WAVE"), ("flac", b"fLaC")])
def test_audio_validation_requires_a_decodable_frame(tmp_path, extension, header):
    valid = tmp_path / f"recording.{extension}"
    soundfile.write(valid, np.zeros(64), 8000)
    assert validate_artifact_paths([str(valid)]).ok

    partial = tmp_path / f"partial.{extension}"
    partial.write_bytes(header + b"\0" * 8)
    issues = validate_artifact_paths([str(partial)]).issues
    assert [issue.code for issue in issues] == ["audio_decode_invalid"]
