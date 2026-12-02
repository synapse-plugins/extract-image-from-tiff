"""SMB 등 원격 스토리지 소스도 file_system 소스와 같은 결과로 추출한다 (SYN-8196).

원격 스토리지의 경로 객체(``SMBPath`` 등 UPath)는 ``os.PathLike`` 가 아니다.
fsspec memory 파일시스템의 UPath 가 같은 성질을 가져 원격 소스를 대신한다.
"""

from __future__ import annotations

import io
import os
import shutil
from pathlib import Path

import pytest
from PIL import Image
from upath import UPath

from plugin.steps import ExtractTiffImagesStep


class Context:
    def __init__(self, organized_files: list[dict], pathlib_cwd) -> None:
        self.organized_files = organized_files
        self.pathlib_cwd = pathlib_cwd
        self.params: dict = {'extra_params': {'output_format': 'png'}}

    def log(self, event: str, data: dict, file: str | None = None) -> None:
        pass


@pytest.fixture(params=['file_system', 'remote'])
def source_root(request, tmp_path: Path):
    if request.param == 'file_system':
        return tmp_path / 'source'
    return UPath(f'memory:///syn-8196/{tmp_path.name}')


def _multi_page_tiff() -> bytes:
    frames = [Image.new('RGB', (16, 12), color) for color in ('red', 'green', 'blue')]
    buffer = io.BytesIO()
    frames[0].save(buffer, format='TIFF', save_all=True, append_images=frames[1:])
    return buffer.getvalue()


def test_tiff_source_extracts_every_frame_locally(source_root) -> None:
    source = source_root / 'image_1' / 'scan.tif'
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(_multi_page_tiff())
    context = Context([{'files': {'image_1': source}, 'meta': {}}], source_root)
    step = ExtractTiffImagesStep()

    assert not step.can_skip(context)
    result = step.execute(context)

    try:
        assert result.success, result.error
        frames = [entry['files']['image_1'] for entry in context.organized_files]
        # SYN-4589: '{원본파일명}_{index#}.파일포맷', 번호는 1부터 (SYN-8335)
        assert [p.name for p in frames] == ['scan_1.png', 'scan_2.png', 'scan_3.png']
        assert all(isinstance(p, Path) and p.stat().st_size > 0 for p in frames)
        assert {entry['meta']['origin_file_name'] for entry in context.organized_files} == {'scan.tif'}
        if not isinstance(source_root, os.PathLike):
            assert [p.name for p in source_root.rglob('*') if p.is_file()] == ['scan.tif']
    finally:
        shutil.rmtree(context.params.get('temp_path', ''), ignore_errors=True)
