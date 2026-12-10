#!/usr/bin/env python3

"""Computes aggregate bucket disk usage stats."""

import gzip
import hashlib
import json
import logging
import sys
from collections import defaultdict

import google.api_core.exceptions
from cloudpathlib import AnyPath
from google.cloud import storage
from humanize import naturalsize

from cpg_utils.config import get_access_level

# It's important not to list the `archive` bucket here, as Class B operations are very
# expensive for that storage class.
BUCKET_SUFFIXES = [
    'main',
    'main-analysis',
    'main-tmp',
    'main-upload',
    'main-web',
    'test',
    'test-analysis',
    'test-tmp',
    'test-upload',
    'test-web',
]

STORAGE_COST_MONTHLY_PER_GB_SYDNEY = {
    'STANDARD': 0.023,
    'NEARLINE': 0.016,
    'COLDLINE': 0.006,
    'ARCHIVE': 0.0025,
}

# Balance hash size and collision risk, 128 bits is a reasonable compromise
CONTENT_HASH_BYTES = 16  # 128 bits
CONTENT_HASH_MODULUS = 2 ** (8 * CONTENT_HASH_BYTES)

# Keep a record of large individual files over this threshold
LARGE_FILE_MIN_BYTES = 2**30  # 1 GiB
LARGE_FILES_SUFFIX = '.large_files.json.gz'


def content_hash(blob: storage.Blob) -> int:
    """
    Generate 128-bit number identifying the blob's contents

    This uses the GCS CRC32C hash as that will always exist. MD5 hash won't be there
    if file was part of a multipart upload. Also includes the blob size in the
    hash to avoid the chance of a collision.
    """
    digest = hashlib.sha256(f'{blob.size}:{blob.crc32c}'.encode()).digest()
    return int.from_bytes(digest[:CONTENT_HASH_BYTES], 'big')


def hash_to_hex(hash_value: int) -> str:
    """
    Content hashes are stored as hex, as a 128 bit number in JSON would cause
    problems for JSON parsers that expect max 53 bits (ie, javascript)

    >>> hash_to_hex(255)
    '000000000000000000000000000000ff'
    """
    return hash_value.to_bytes(CONTENT_HASH_BYTES, 'big').hex()


def aggregate_level(name: str) -> str:
    """
    Returns a prefix for the given blob name at the folder or Hail table level.

    >>> aggregate_level('some/folder/and/a/filename.bam')
    'some/folder/and/a'
    >>> aggregate_level('some/folder/and/a/hail_table.ht/index/files/part12345')
    'some/folder/and/a/hail_table.ht'
    >>> aggregate_level('some/folder/and/a/hail_matrix_table.mt/index/files/part12345')
    'some/folder/and/a/hail_matrix_table.mt'
    >>> aggregate_level('file_in_root.cram')
    """
    if (ht_index := name.find('.ht/')) != -1:
        return name[: ht_index + 3]
    if (mt_index := name.find('.mt/')) != -1:
        return name[: mt_index + 3]
    if (vds_index := name.find('.vds/')) != -1:
        return name[: vds_index + 4]
    if name.startswith('batch-tmp'):
        return name[:9]
    if (batch_tmp_index := name.rfind('/batch-tmp')) != -1:
        return name[: batch_tmp_index + 10]
    if (slash_index := name.rfind('/')) != -1:
        return name[:slash_index]
    return ''  # Root level


def is_hail_internal(name: str) -> bool:
    """
    Whether the blob is part of a Hail table / matrix table / VDS.

    >>> is_hail_internal('some/folder/and/a/hail_table.ht/index/files/part12345')
    True
    >>> is_hail_internal('some/folder/and/a/filename.bam')
    False
    """
    return any(ext in name for ext in ('.ht/', '.mt/', '.vds/'))


def write_json_gz(path: str, data: dict):
    """Write data as gzipped JSON to a local or cloud path."""
    logging.info(f'Writing results to {path}...')
    with AnyPath(path).open('wb') as f, gzip.open(f, 'wt') as gzf:
        json.dump(data, gzf)


def main():
    """Main entrypoint."""
    if len(sys.argv) != 3:  # noqa: PLR2004
        print('Usage: disk_usage.py <dataset> <output.json.gz>')
        sys.exit(1)

    # Don't print DEBUG logs from urllib3.connectionpool.
    logging.getLogger().setLevel(logging.INFO)

    storage_client = storage.Client()
    dataset = sys.argv[1]

    access_level = get_access_level()

    aggregate_stats: defaultdict[str, defaultdict[str, int]] = defaultdict(
        lambda: defaultdict(int),
    )
    large_files: dict[str, dict[str, int | float | str]] = {}
    for bucket_suffix in BUCKET_SUFFIXES:
        if access_level == 'test' and not bucket_suffix.startswith('test'):
            continue  # Skip main buckets when testing.

        bucket_name = f'cpg-{dataset}-{bucket_suffix}'
        count_stats_for_bucket(
            storage_client=storage_client,
            aggregate_stats_container=aggregate_stats,
            large_files_container=large_files,
            bucket_name=bucket_name,
        )

    # Folder hashes are summed as ints while counting, so convert them at the end.
    # Large file hashes are already stored as hex.
    for stats in aggregate_stats.values():
        stats['content_hash'] = hash_to_hex(stats['content_hash'])  # type: ignore[assignment]

    output = sys.argv[2]
    write_json_gz(output, aggregate_stats)

    large_files_output_path = output.removesuffix('.json.gz') + LARGE_FILES_SUFFIX
    write_json_gz(large_files_output_path, large_files)


def count_stats_for_bucket(
    storage_client: storage.Client,
    aggregate_stats_container: defaultdict,
    large_files_container: dict,
    bucket_name: str,
):
    """
    Calculate blob statistics for the given bucket and
    put them in the aggregate_stats_container. Large individual files
    are also recorded individually in large_files_container
    """
    try:
        logging.info(f'Listing blobs in {bucket_name}...')
        blobs = storage_client.list_blobs(bucket_name)
        count = 0
        for blob in blobs:
            count += 1
            if count % 10**6 == 0:
                s = naturalsize(sys.getsizeof(aggregate_stats_container))
                logging.info(f'{count // 10**6} M blobs... aggregate dict is using {s}')
            folder = f'/{aggregate_level(blob.name)}'
            # Don't compute blob hash for empty files/folders
            blob_hash = content_hash(blob) if blob.size else 0
            size_in_gb = blob.size / 2**30
            # Assumes the bucket is in Sydney.
            blob_cost = (
                size_in_gb * STORAGE_COST_MONTHLY_PER_GB_SYDNEY[blob.storage_class]
            )
            if blob.size >= LARGE_FILE_MIN_BYTES and not is_hail_internal(blob.name):
                large_files_container[f'gs://{bucket_name}/{blob.name}'] = {
                    'size': blob.size,
                    f'{blob.storage_class}_bytes': blob.size,
                    'num_blobs': 1,
                    'content_hash': hash_to_hex(blob_hash),
                    'monthly_storage_cost': blob_cost,
                }
            while True:
                path = f'gs://{bucket_name}{folder}'
                stats = aggregate_stats_container[path]
                stats['size'] += blob.size
                stats[f'{blob.storage_class}_bytes'] += blob.size
                stats['num_blobs'] += 1

                # Files aren't in any partcular order, so to get a consistent
                # hash, we add the 128 bit hash numbers together. In the same
                # way that 1 + 2 is the same as 2 + 1, the same holds true for
                # these large hash numbers. They are modulo 2^128 so that the
                # hash size doesn't continue to grow as more hashes are added
                # This increases collision risk but should remain very low
                #
                # This approach is outlined in this article:
                # https://www.jeremykun.com/2021/10/14/group-actions-and-hashing-unordered-multisets/
                # Which identifies the downside that empty files can't be included
                # in the hash. That isn't too much of a problem for this solution
                # as we primiarly want to be able to use the has to find large
                # folders that exist in multiple places.
                stats['content_hash'] = (
                    stats['content_hash'] + blob_hash
                ) % CONTENT_HASH_MODULUS
                stats['monthly_storage_cost'] += blob_cost
                if not folder:
                    break
                folder = folder[: folder.rfind('/')]

        logging.info(f'{bucket_name} contains {count} blobs.')

    except google.api_core.exceptions.NotFound:
        logging.warning(f'Bucket {bucket_name} not found.')
        return


if __name__ == '__main__':
    main()
