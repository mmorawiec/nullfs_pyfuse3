"""
Test suite for NullFS file system implementation.

The test suite contains:
- unit tests for the NullFS class (tests with fs_obj fixture)
- functional tests for the NullFS file system (tests with fs_run_dir fixture)
"""

import errno
import os
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path
import pytest
import trio
from pyfuse3 import FUSEError, ROOT_INODE
from nullfs import NullFS


@pytest.fixture
def fs_obj(tmp_path: Path) -> NullFS:
    """
    Prepare NullFS file system object with the temporary directory.
    """
    mountpoint: Path = tmp_path / "mount_dir"
    mountpoint.mkdir()
    return NullFS(mountpoint)


def test_fs_obj_root_inode(fs_obj: NullFS):
    """
    Test if NullFS root inode is present in new NullFS object.
    """
    root = fs_obj._get_inode(ROOT_INODE)
    assert root.attr.st_ino == ROOT_INODE
    assert root.attr.st_nlink == 2


def test_fs_obj_st_nlink(fs_obj: NullFS):
    """
    Test if st_nlink is initialized and updated properly on file and subdirectory creation/deletion.
    """
    root = fs_obj._get_inode(ROOT_INODE)
    uid = 1000
    gid = 1000
    umask = 0o022
    file_mode = stat.S_IFREG | 0o644
    dir_mode = stat.S_IFDIR | 0o755

    assert root.attr.st_nlink == 2

    file_inode = fs_obj._add_inode(ROOT_INODE, b"file", file_mode, uid, gid, umask)
    assert file_inode.attr.st_nlink == 1
    assert root.attr.st_nlink == 2

    dir_inode = fs_obj._add_inode(ROOT_INODE, b"dir", dir_mode, uid, gid, umask)
    assert dir_inode.attr.st_nlink == 2
    assert root.attr.st_nlink == 3

    fs_obj._remove_inode(ROOT_INODE, b"file")
    assert file_inode.attr.st_nlink == 0
    assert root.attr.st_nlink == 3

    fs_obj._remove_inode(ROOT_INODE, b"dir")
    assert dir_inode.attr.st_nlink == 0
    assert root.attr.st_nlink == 2


def test_fs_obj_file_add_and_remove(fs_obj: NullFS):
    """
    Test if file can be added and removed from the NullFS object.
    """
    parent_inode = ROOT_INODE
    name = b"file"
    mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)

    inode_data = fs_obj._get_inode_by_name(parent_inode, name)
    assert inode_data.name == name
    assert inode_data.attr.st_mode == mode
    assert inode_data.attr.st_uid == uid
    assert inode_data.attr.st_gid == gid

    fs_obj._remove_inode(parent_inode, name)
    with pytest.raises(FUSEError):
        fs_obj._get_inode_by_name(parent_inode, name)


def test_fs_obj_add_inode_rejects_non_dir_parent(fs_obj: NullFS):
    """
    Test if _add_inode rejects a non-directory parent with ENOTDIR.
    """
    parent_inode = ROOT_INODE
    file_name = b"file"
    file_mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    file_inode = fs_obj._add_inode(parent_inode, file_name, file_mode, uid, gid, umask)

    child_name = b"child"
    with pytest.raises(FUSEError) as exc_info:
        fs_obj._add_inode(file_inode.attr.st_ino, child_name, file_mode, uid, gid, umask)
    assert exc_info.value.errno == errno.ENOTDIR


def test_fs_obj_add_inode_rejects_duplicate_name(fs_obj: NullFS):
    """
    Test if _add_inode rejects an already existing name with EEXIST
    and leaves the existing inode in place.
    """
    parent_inode = ROOT_INODE
    name = b"file"
    file_mode = stat.S_IFREG | 0o644
    dir_mode = stat.S_IFDIR | 0o755
    uid = 1000
    gid = 1000
    umask = 0o022
    inode_data = fs_obj._add_inode(parent_inode, name, file_mode, uid, gid, umask)

    for mode in (file_mode, dir_mode):
        with pytest.raises(FUSEError) as exc_info:
            fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)
        assert exc_info.value.errno == errno.EEXIST

    assert fs_obj._get_inode_by_name(parent_inode, name) is inode_data


def test_fs_obj_readdir_resumes_from_start_id(fs_obj: NullFS, monkeypatch: pytest.MonkeyPatch):
    """
    Test if NullFS.readdir lists all entries when the listing is split into multiple calls.
    """
    parent_inode = ROOT_INODE
    names = [b"file1", b"file2", b"file3"]
    mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    for name in names:
        fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)

    replies = []

    def fake_readdir_reply(token, name, _attr, next_id):
        # Token holds the number of entries that still fit in the reply buffer.
        if token[0] == 0:
            return False
        token[0] -= 1
        replies.append((name, next_id))
        return True

    monkeypatch.setattr("nullfs.readdir_reply", fake_readdir_reply)

    # opendir() and readdir() are async, so trio.run() is needed to execute them from this sync test.
    fh = trio.run(fs_obj.opendir, parent_inode, None)
    trio.run(fs_obj.readdir, fh, 0, [2])
    assert [name for name, _ in replies] == [b"file1", b"file2"]

    trio.run(fs_obj.readdir, fh, replies[-1][1], [2])
    assert [name for name, _ in replies] == [b"file1", b"file2", b"file3"]

    trio.run(fs_obj.readdir, fh, replies[-1][1], [2])
    assert len(replies) == len(names)


def test_fs_obj_readdir_after_unlink_does_not_skip(fs_obj: NullFS, monkeypatch: pytest.MonkeyPatch):
    """
    Test if deleting entries between readdir calls does not cause remaining entries to be skipped.
    """
    parent_inode = ROOT_INODE
    names = [b"file1", b"file2", b"file3", b"file4"]
    mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    for name in names:
        fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)

    replies = []

    def fake_readdir_reply(token, name, _attr, next_id):
        if token[0] == 0:
            return False
        token[0] -= 1
        replies.append((name, next_id))
        return True

    monkeypatch.setattr("nullfs.readdir_reply", fake_readdir_reply)

    # opendir() and readdir() are async, so trio.run() is needed to execute them from this sync test.
    fh = trio.run(fs_obj.opendir, parent_inode, None)
    trio.run(fs_obj.readdir, fh, 0, [2])
    assert [name for name, _ in replies] == [b"file1", b"file2"]

    # Remove the already-listed entries before the next readdir call (as e.g. `rm -r` does).
    fs_obj._remove_inode(parent_inode, b"file1")
    fs_obj._remove_inode(parent_inode, b"file2")

    trio.run(fs_obj.readdir, fh, replies[-1][1], [2])
    assert [name for name, _ in replies] == [b"file1", b"file2", b"file3", b"file4"]


def test_fs_obj_file_open_and_close(fs_obj: NullFS):
    """
    Test if file can be opened and closed with the NullFS object.
    """
    parent_inode = ROOT_INODE
    name = b"file"
    mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    inode_data = fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)

    fh = fs_obj._open(inode_data.attr.st_ino)
    assert fs_obj._get_inode_by_fh(fh) == inode_data.attr.st_ino

    fs_obj._close(fh)
    with pytest.raises(FUSEError):
        fs_obj._get_inode_by_fh(fh)


def test_fs_obj_open_flags(fs_obj: NullFS):
    """
    Test if NullFS.open only allows write-only access mode (O_WRONLY).
    """
    parent_inode = ROOT_INODE
    name = b"file"
    mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    inode_data = fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)
    ino = inode_data.attr.st_ino

    # open() is async, so trio.run() is needed to execute it from this sync test.
    file_info = trio.run(fs_obj.open, ino, os.O_WRONLY, None)
    assert fs_obj._get_inode_by_fh(file_info.fh) == ino
    fs_obj._close(file_info.fh)

    file_info_append = trio.run(fs_obj.open, ino, os.O_WRONLY | os.O_APPEND, None)
    assert fs_obj._get_inode_by_fh(file_info_append.fh) == ino
    fs_obj._close(file_info_append.fh)

    for flags in (os.O_RDONLY, os.O_RDWR, os.O_RDONLY | os.O_NONBLOCK, os.O_RDWR | os.O_APPEND):
        with pytest.raises(FUSEError) as exc_info:
            trio.run(fs_obj.open, ino, flags, None)
        assert exc_info.value.errno == errno.EACCES


def test_fs_obj_fsync(fs_obj: NullFS):
    """
    Test if NullFS.fsync is a no-op that succeeds.
    """
    parent_inode = ROOT_INODE
    name = b"file"
    mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    inode_data = fs_obj._add_inode(parent_inode, name, mode, uid, gid, umask)

    # fsync() is async, so trio.run() is needed to execute it from this sync test.
    fh = fs_obj._open(inode_data.attr.st_ino)
    trio.run(fs_obj.fsync, fh, False)
    trio.run(fs_obj.fsync, fh, True)
    fs_obj._close(fh)


def test_fs_obj_fsyncdir(fs_obj: NullFS):
    """
    Test if NullFS.fsyncdir is a no-op that succeeds.
    """
    parent_inode = ROOT_INODE

    # opendir() and fsyncdir() are async, so trio.run() is needed to execute them from this sync test.
    dir_fh = trio.run(fs_obj.opendir, parent_inode, None)
    trio.run(fs_obj.fsyncdir, dir_fh, False)
    trio.run(fs_obj.fsyncdir, dir_fh, True)
    fs_obj._close(dir_fh)


def test_fs_obj_statfs(fs_obj: NullFS):
    """
    Test if NullFS.statfs reports synthetic free capacity and tracks allocated inodes.
    """
    # statfs() is async, so trio.run() is needed to execute it from this sync test.
    stat_before = trio.run(fs_obj.statfs, None)
    assert stat_before.f_bsize == 4096
    assert stat_before.f_frsize == 4096
    assert stat_before.f_blocks > 0
    assert stat_before.f_bfree == stat_before.f_blocks
    assert stat_before.f_bavail == stat_before.f_blocks
    assert stat_before.f_ffree == stat_before.f_files - 1
    assert stat_before.f_namemax == 255

    fs_obj._add_inode(ROOT_INODE, b"file", stat.S_IFREG | 0o644, 1000, 1000, 0o022)
    stat_after = trio.run(fs_obj.statfs, None)
    assert stat_after.f_ffree == stat_before.f_ffree - 1
    assert stat_after.f_favail == stat_before.f_favail - 1


def test_fs_obj_open_rejects_dir(fs_obj: NullFS):
    """
    Test if NullFS.open rejects directories with EISDIR.
    """
    parent_inode = ROOT_INODE
    dir_name = b"dir"
    dir_mode = stat.S_IFDIR | 0o755
    uid = 1000
    gid = 1000
    umask = 0o022
    dir_inode = fs_obj._add_inode(parent_inode, dir_name, dir_mode, uid, gid, umask)

    # open() is async, so trio.run() is needed to execute it from this sync test.
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.open, dir_inode.attr.st_ino, os.O_WRONLY, None)
    assert exc_info.value.errno == errno.EISDIR


def test_fs_obj_opendir_rejects_non_dir(fs_obj: NullFS):
    """
    Test if NullFS.opendir rejects non-directories with ENOTDIR.
    """
    parent_inode = ROOT_INODE
    file_name = b"file"
    file_mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    file_inode = fs_obj._add_inode(parent_inode, file_name, file_mode, uid, gid, umask)

    # opendir() is async, so trio.run() is needed to execute it from this sync test.
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.opendir, file_inode.attr.st_ino, None)
    assert exc_info.value.errno == errno.ENOTDIR


def test_fs_obj_file_add_to_directory(fs_obj: NullFS):
    """
    Test if file can be added and removed from the directory added to NullFS object.
    """
    parent_inode = ROOT_INODE
    dir_name = b"dir"
    dir_mode = stat.S_IFDIR | 0o755
    uid = 1000
    gid = 1000
    umask = 0o022
    fs_obj._add_inode(parent_inode, dir_name, dir_mode, uid, gid, umask)
    dir_inode = fs_obj._get_inode_by_name(parent_inode, dir_name)

    file_name = b"file"
    file_mode = stat.S_IFREG | 0o644
    fs_obj._add_inode(dir_inode.attr.st_ino, file_name, file_mode, uid, gid, umask)
    fs_obj._get_inode_by_name(dir_inode.attr.st_ino, file_name)

    fs_obj._remove_inode(dir_inode.attr.st_ino, file_name)
    with pytest.raises(FUSEError):
        fs_obj._get_inode_by_name(dir_inode.attr.st_ino, file_name)


def test_fs_obj_dir_remove_nonempty(fs_obj: NullFS):
    """
    Test if non-empty directory cannot be removed from the NullFS object.
    """
    parent_inode = ROOT_INODE
    dir_name = b"dir"
    dir_mode = stat.S_IFDIR | 0o755
    uid = 1000
    gid = 1000
    umask = 0o022
    dir_inode = fs_obj._add_inode(parent_inode, dir_name, dir_mode, uid, gid, umask)

    file_name = b"file"
    file_mode = stat.S_IFREG | 0o644
    fs_obj._add_inode(dir_inode.attr.st_ino, file_name, file_mode, uid, gid, umask)

    with pytest.raises(FUSEError):
        fs_obj._remove_inode(parent_inode, dir_name)


def test_fs_obj_unlink_rejects_dir(fs_obj: NullFS):
    """
    Test if NullFS.unlink rejects directories with EISDIR.
    """
    parent_inode = ROOT_INODE
    dir_name = b"dir"
    dir_mode = stat.S_IFDIR | 0o755
    uid = 1000
    gid = 1000
    umask = 0o022
    fs_obj._add_inode(parent_inode, dir_name, dir_mode, uid, gid, umask)

    # unlink() is async, so trio.run() is needed to execute it from this sync test.
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.unlink, parent_inode, dir_name, None)
    assert exc_info.value.errno == errno.EISDIR


def test_fs_obj_rmdir_rejects_non_dir(fs_obj: NullFS):
    """
    Test if NullFS.rmdir rejects non-directories with ENOTDIR.
    """
    parent_inode = ROOT_INODE
    file_name = b"file"
    file_mode = stat.S_IFREG | 0o644
    uid = 1000
    gid = 1000
    umask = 0o022
    fs_obj._add_inode(parent_inode, file_name, file_mode, uid, gid, umask)

    # rmdir() is async, so trio.run() is needed to execute it from this sync test.
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.rmdir, parent_inode, file_name, None)
    assert exc_info.value.errno == errno.ENOTDIR


def test_fs_obj_rename_file(fs_obj: NullFS):
    """
    Test renaming and moving files, overwriting existing files, and rejecting overwriting a directory.
    """
    uid = 1000
    gid = 1000
    umask = 0o022
    file_mode = stat.S_IFREG | 0o644
    dir_mode = stat.S_IFDIR | 0o755

    src = fs_obj._add_inode(ROOT_INODE, b"src", file_mode, uid, gid, umask)
    target_dir = fs_obj._add_inode(ROOT_INODE, b"dir", dir_mode, uid, gid, umask)

    # Rename within same directory
    trio.run(fs_obj.rename, ROOT_INODE, b"src", ROOT_INODE, b"renamed", 0, None)
    assert fs_obj._get_inode_by_name(ROOT_INODE, b"renamed") is src
    with pytest.raises(FUSEError) as exc_info:
        fs_obj._get_inode_by_name(ROOT_INODE, b"src")
    assert exc_info.value.errno == errno.ENOENT

    # Move into another directory, overwriting an existing file
    fs_obj._add_inode(target_dir.attr.st_ino, b"dst", file_mode, uid, gid, umask)
    trio.run(fs_obj.rename, ROOT_INODE, b"renamed", target_dir.attr.st_ino, b"dst", 0, None)
    assert fs_obj._get_inode_by_name(target_dir.attr.st_ino, b"dst") is src

    # Reject overwriting a directory with a file
    fs_obj._add_inode(ROOT_INODE, b"file", file_mode, uid, gid, umask)
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.rename, ROOT_INODE, b"file", ROOT_INODE, b"dir", 0, None)
    assert exc_info.value.errno == errno.EISDIR


def test_fs_obj_rename_dir(fs_obj: NullFS):
    """
    Test renaming and moving directories, st_nlink updates, and invalid rename errors.
    """
    uid = 1000
    gid = 1000
    umask = 0o022
    file_mode = stat.S_IFREG | 0o644
    dir_mode = stat.S_IFDIR | 0o755

    root = fs_obj._get_inode(ROOT_INODE)
    dir_a = fs_obj._add_inode(ROOT_INODE, b"dir_a", dir_mode, uid, gid, umask)
    dir_b = fs_obj._add_inode(ROOT_INODE, b"dir_b", dir_mode, uid, gid, umask)
    assert root.attr.st_nlink == 4
    assert dir_b.attr.st_nlink == 2

    # Move dir_a into dir_b and verify st_nlink updates on both parents
    trio.run(fs_obj.rename, ROOT_INODE, b"dir_a", dir_b.attr.st_ino, b"moved", 0, None)
    assert fs_obj._get_inode_by_name(dir_b.attr.st_ino, b"moved") is dir_a
    assert root.attr.st_nlink == 3
    assert dir_b.attr.st_nlink == 3

    # Reject moving a directory into its own subtree
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.rename, ROOT_INODE, b"dir_b", dir_a.attr.st_ino, b"cycle", 0, None)
    assert exc_info.value.errno == errno.EINVAL

    # Reject overwriting a non-empty directory
    dir_c = fs_obj._add_inode(ROOT_INODE, b"dir_c", dir_mode, uid, gid, umask)
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.rename, ROOT_INODE, b"dir_c", ROOT_INODE, b"dir_b", 0, None)
    assert exc_info.value.errno == errno.ENOTEMPTY

    # Reject overwriting a file with a directory
    fs_obj._add_inode(ROOT_INODE, b"file", file_mode, uid, gid, umask)
    with pytest.raises(FUSEError) as exc_info:
        trio.run(fs_obj.rename, ROOT_INODE, b"dir_c", ROOT_INODE, b"file", 0, None)
    assert exc_info.value.errno == errno.ENOTDIR


@pytest.fixture(scope="session")
def fs_run_dir(tmp_path_factory: pytest.TempPathFactory):
    """
    Prepare running NullFS file system in the temporary directory for the test session duration.
    """
    mount_dir: Path = tmp_path_factory.mktemp("mount_dir")
    nullfs_script: Path = Path(__file__).resolve().parent / "nullfs.py"
    proc = subprocess.Popen([sys.executable, str(nullfs_script), str(mount_dir)])

    try:
        # Poll until the filesystem is mounted or the process exits prematurely.
        deadline = time.monotonic() + 5.0
        while not mount_dir.is_mount():
            if proc.poll() is not None:
                raise RuntimeError(f"nullfs.py exited unexpectedly with code {proc.returncode}")
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for NullFS to mount at {mount_dir}")
            time.sleep(0.05)

        yield mount_dir
    finally:
        # Unmount cleanly before terminating so FUSE does not leave a disconnected endpoint.
        if mount_dir.is_mount():
            umount_cmd = ["fusermount3", "-u"] if shutil.which("fusermount3") else ["umount"]
            subprocess.run([*umount_cmd, str(mount_dir)], check=False)

        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def test_fs_run_mount_dir(fs_run_dir: Path):
    """
    Test if NullFS mount directory is valid and empty.
    """
    assert fs_run_dir.is_mount()
    assert not any(fs_run_dir.iterdir())


def test_fs_run_file_create_write_remove(fs_run_dir: Path):
    """
    Test if regular file:
    - can be created,
    - can be written,
    - cannot be read,
    - can be removed,
    in the NullFS file system.
    """
    file_path: Path = fs_run_dir / "testfile.txt"
    assert not file_path.exists()
    subprocess.run(["touch", file_path], check=True)
    assert file_path.is_file()

    with open(file_path, "wb") as f:
        f.write(b"Hello, World!")
    assert file_path.stat().st_size == 0

    with pytest.raises(subprocess.CalledProcessError):
        subprocess.run(["cat", file_path], check=True)

    subprocess.run(["rm", file_path], check=True)
    assert not file_path.exists()


def test_fs_run_file_open_modes(fs_run_dir: Path):
    """
    Test if an existing file can only be opened in write-only mode.
    """
    file_path: Path = fs_run_dir / "open_modes_test.txt"
    subprocess.run(["touch", file_path], check=True)
    try:
        fd = os.open(file_path, os.O_WRONLY)
        os.close(fd)

        for flags in (os.O_RDONLY, os.O_RDWR):
            with pytest.raises(PermissionError) as exc_info:
                os.open(file_path, flags)
            assert exc_info.value.errno == errno.EACCES
    finally:
        file_path.unlink(missing_ok=True)


def test_fs_run_dir_create_remove(fs_run_dir: Path):
    """
    Test if directory can be created and removed in the NullFS file system.
    """
    dir_path: Path = fs_run_dir / "testdir"
    assert not dir_path.exists()
    subprocess.run(["mkdir", dir_path], check=True)
    assert dir_path.is_dir()

    subprocess.run(["rmdir", dir_path], check=True)
    assert not dir_path.exists()


def test_fs_run_rename(fs_run_dir: Path):
    """
    Test renaming files and directories in the mounted NullFS file system.
    """
    src_file = fs_run_dir / "rename_src.txt"
    dst_file = fs_run_dir / "rename_dst.txt"
    src_dir = fs_run_dir / "rename_dir_src"
    dst_dir = fs_run_dir / "rename_dir_dst"
    try:
        src_file.touch()
        src_file.rename(dst_file)
        assert not src_file.exists()
        assert dst_file.is_file()

        src_dir.mkdir()
        src_dir.rename(dst_dir)
        assert not src_dir.exists()
        assert dst_dir.is_dir()
    finally:
        src_file.unlink(missing_ok=True)
        dst_file.unlink(missing_ok=True)
        if src_dir.exists():
            src_dir.rmdir()
        if dst_dir.exists():
            dst_dir.rmdir()


def test_fs_run_fsync(fs_run_dir: Path):
    """
    Test if fsync/fdatasync on a file and fsync on a directory succeed on the mounted NullFS.
    """
    file_path: Path = fs_run_dir / "fsync_test.txt"
    try:
        fd = os.open(file_path, os.O_CREAT | os.O_WRONLY)
        try:
            os.write(fd, b"Hello, World!")
            os.fsync(fd)
            os.fdatasync(fd)
        finally:
            os.close(fd)

        dir_fd = os.open(fs_run_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        file_path.unlink(missing_ok=True)


def test_fs_run_statfs(fs_run_dir: Path):
    """
    Test if statvfs succeeds and reports free capacity on the mounted NullFS.
    """
    st = os.statvfs(fs_run_dir)
    assert st.f_bsize == 4096
    assert st.f_blocks > 0
    assert st.f_bfree == st.f_blocks
    assert st.f_bavail == st.f_blocks
    assert st.f_ffree > 0


def test_fs_run_dir_multi_create_remove(fs_run_dir: Path):
    """
    Test if:
    - 3 nested directories can be created,
    - file can be created, written only and removed from the last directory,
    - created directories and file can be removed recursively,
    in the NullFS file system.
    It mostly executes the same operations as other tests, but in a nested directory structure.
    """
    dir1_path: Path = fs_run_dir / "testdir1"
    assert not dir1_path.exists()
    dir2_path: Path = dir1_path / "testdir2"
    assert not dir2_path.exists()
    dir3_path: Path = dir2_path / "testdir3"
    assert not dir3_path.exists()
    subprocess.run(["mkdir", "-p", dir3_path], check=True)
    assert dir1_path.is_dir()
    assert dir2_path.is_dir()
    assert dir3_path.is_dir()

    file_path: Path = dir3_path / "testfile.txt"
    assert not file_path.exists()
    subprocess.run(["touch", file_path], check=True)
    assert file_path.is_file()

    with open(file_path, "wb") as f:
        f.write(b"Hello, World!")
    assert file_path.stat().st_size == 0

    with pytest.raises(subprocess.CalledProcessError):
        subprocess.run(["cat", file_path], check=True)

    subprocess.run(["rm", "-fr", dir1_path], check=True)
    assert not dir1_path.exists()
    assert not dir2_path.exists()
    assert not dir3_path.exists()
    assert not file_path.exists()
