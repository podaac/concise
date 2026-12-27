"""Merging granules where a variable is missing from one of them."""
import netCDF4 as nc
import numpy as np
import pytest

from podaac.merger import merge


def _make_granule(path, has_var, datatype, fill_value, group_path):
    with nc.Dataset(path, 'w') as dataset:
        group = dataset if group_path == '/' else dataset.createGroup(group_path)
        group.createDimension('x', 4)
        group.createVariable('always', 'f4', ('x',))[:] = np.arange(4)

        if has_var:
            var = group.createVariable('sometimes', datatype, ('x',), fill_value=fill_value)
            var[:] = np.arange(4) + 1


@pytest.mark.parametrize('process_count', [1, 2])
@pytest.mark.parametrize('group_path', ['/', '/data'])
@pytest.mark.parametrize('fill_value', [None, 99])
@pytest.mark.parametrize('datatype', ['i2', 'i4', 'i8', 'f4', 'f8'])
def test_missing_variable_is_filled(tmp_path, datatype, fill_value, group_path, process_count):
    """The granule without the variable must only contain fill values"""
    present, missing = tmp_path / 'present.nc', tmp_path / 'missing.nc'
    _make_granule(present, True, datatype, fill_value, group_path)
    _make_granule(missing, False, datatype, fill_value, group_path)

    output = tmp_path / 'merged.nc'
    merge.merge_netcdf_files([present, missing], str(output), [], process_count=process_count)

    expected = nc.default_fillvals[datatype] if fill_value is None else fill_value

    with nc.Dataset(output) as dataset:
        dataset.set_auto_maskandscale(False)
        var = dataset[f'{group_path}/sometimes']
        np.testing.assert_array_equal(var[0], np.arange(4) + 1)
        np.testing.assert_array_equal(var[1], np.full(4, expected, dtype=datatype))
