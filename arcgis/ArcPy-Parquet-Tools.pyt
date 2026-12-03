# -*- coding: utf-8 -*-
import importlib.util
from pathlib import Path
import sys

import arcpy
import pyarrow.parquet as pq

# import the local library, either if in system environment, or through relative path
if importlib.util.find_spec("arcpy_parquet") is None:
    dir_src = Path(__file__).parent.parent / "src"
    pkg_dir_lst = [pth for pth in dir_src.glob("*") if pth.stem == "arcpy_parquet"]
    if len(pkg_dir_lst) == 0:
        raise Exception(
            'To use ArcPy-Parquet-Tools, you need to either run "make env" or keep the toolbox with '
            "the project."
        )
    else:
        sys.path.insert(0, str(dir_src))

from arcpy_parquet import (
    create_schema_file,
    features_to_parquet,
    get_geometry_columns,
    parquet_to_features,
)
from arcpy_parquet.utils._pyt import deactivate_parameter
from arcpy_parquet.utils._pyarrow import get_partition_strings


# add flag to detect if h3 available
has_h3 = False if importlib.util.find_spec("h3") is None else True


class Toolbox(object):
    def __init__(self):
        """Define the toolbox (the name of the toolbox is the name of the .pyt file)."""
        self.label = "ArcPy-Parquet-Tools"
        self.alias = "arcpyParquetTools"

        # List of tool classes associated with this toolbox
        self.tools = [GeoparquetToFeatureClass, FeatureClassToParquet, CreateSchemaFile]


class FeatureClassToParquet(object):
    def __init__(self):
        self.label = "Feature Class to Parquet"
        self.description = (
            "Convert a Feature Class to properly formatted Parquet for use with Spark."
        )

    def getParameterInfo(self):

        input_table = arcpy.Parameter(
            name="input_table",
            displayName="Input Feature Class",
            direction="Input",
            datatype="GPFeatureLayer",
            parameterType="Required",
        )

        output_parquet = arcpy.Parameter(
            name="pqt_pth",
            displayName="Output Parquet",
            direction="Output",
            datatype="DEFolder",
            parameterType="Required",
        )

        partitioning_columns = arcpy.Parameter(
            name="partitioning_columns",
            displayName="Partitioning Columns",
            datatype="Field",
            parameterType="Optional",
            direction="Input",
            multiValue=True  # key setting for multi-select
        )
        partitioning_columns.enabled = True
        partitioning_columns.parameterDependencies = [input_table.name]

        geometry_format = arcpy.Parameter(
            name="geometry_format",
            displayName="Geometry Format",
            direction="Input",
            datatype="GPString",
            category="Advanced",
            parameterType="Required",
        )
        geometry_format.filter.type = "ValueList"
        export_formats = ["GEOPARQUET", "XY", "GEOJSON"]
        if has_h3:
            export_formats.append("H3")
        geometry_format.filter.list = export_formats
        geometry_format.value = "GEOPARQUET"

        param_lst = [input_table, output_parquet, partitioning_columns, geometry_format]

        return param_lst

    def isLicensed(self):
        return True

    def updateParameters(self, parameters):
        return

    def updateMessages(self, parameters):
        return

    def execute(self, parameters, messages):

        # since input can also be layer, get path to  the input data
        in_tbl = parameters[0]
        in_tbl_pth = Path(arcpy.Describe(in_tbl).catalogPath)

        # provide output as actual path object
        out_pqt_pth = Path(parameters[1].valueAsText)

        # get the partition columns as a list if provided
        if parameters[2].value is not None:
            partition_cols = parameters[2].valueAsText.split(";")
        else:
            partition_cols = None

        # get the literal value for the output format
        geometry_format = parameters[3].valueAsText

        features_to_parquet(
            input_features=in_tbl_pth,
            output_parquet=out_pqt_pth,
            partition_columns=partition_cols,
            geometry_format=geometry_format,
            batch_size=300000,
            overwrite=arcpy.env.overwriteOutput,
        )

        return


class GeoparquetToFeatureClass(object):
    def __init__(self):
        self.label = "Geoparquet to Feature Class"
        self.description = (
            "Convert a Geoparquet or Parquet with coordinate columns (X an Y) to a Feature "
            "Class in a GeoDatabase."
        )

    def getParameterInfo(self):
        pqt_pth = arcpy.Parameter(
            name="pqt_pth",
            displayName="Parquet Dataset Directory",
            direction="Input",
            datatype="DEFolder",
            parameterType="Required",
        )

        geom_type = arcpy.Parameter(
            name="geom_type",
            displayName="Geometry Type",
            direction="Input",
            datatype="GPString",
            parameterType="Required",
        )
        geom_type.filter.type = "ValueList"
        fltr_lst = ["GEOPARQUET", "COORDINATES"]
        if has_h3:
            fltr_lst.append("H3")
        geom_type.filter.list = fltr_lst
        geom_type.value = "COORDINATES"

        x_col = arcpy.Parameter(
            name="x_col",
            displayName="Longitude (X) Column",
            datatype="GPString",
            direction="Input",
            parameterType="Optional",
            enabled=True,
        )
        x_col.filter.type = "ValueList"

        y_col = arcpy.Parameter(
            name="y_col",
            displayName="Latitude (Y) Column",
            datatype="GPString",
            direction="Input",
            parameterType="Optional",
            enabled=True,
        )
        y_col.filter.type = "ValueList"

        h3_col = arcpy.Parameter(
            name="h3_col",
            displayName="H3 Index Column",
            datatype="GPString",
            direction="Input",
            parameterType="Optional",
            enabled=False,
        )
        h3_col.filter.type = "ValueList"

        geometry_column = arcpy.Parameter(
            name="geometry_column",
            displayName="GeoParquet Geometry Column (default: primary)",
            datatype="GPString",
            direction="Input",
            category="Advanced",
            parameterType="Optional",
            enabled=False,
        )
        geometry_column.filter.type = "ValueList"

        sptl_ref = arcpy.Parameter(
            name="sptl_ref",
            displayName="Source Spatial Reference (assign; do not transform)",
            direction="Input",
            datatype="GPSpatialReference",
            parameterType="Optional",
            category="Advanced",
        )

        output_sptl_ref = arcpy.Parameter(
            name="output_sptl_ref",
            displayName="Output Spatial Reference (transform)",
            direction="Input",
            datatype="GPSpatialReference",
            parameterType="Optional",
            category="Advanced",
        )

        transformation = arcpy.Parameter(
            name="transformation",
            displayName="Geographic Transformation",
            direction="Input",
            datatype="GPString",
            parameterType="Optional",
            category="Advanced",
        )

        out_fc_pth = arcpy.Parameter(
            name="out_fc_pth",
            displayName="Output Feature Class Path",
            datatype="DEFeatureClass",
            direction="Output",
            parameterType="Required",
        )

        partition = arcpy.Parameter(
            name='partition',
            displayName="Partition",
            direction="Input",
            datatype="GPString",
            parameterType="Optional",
            category="Advanced",
            multiValue=False,
            enabled=False
        )
        partition.filter.type = "ValueList"

        build_idx = arcpy.Parameter(
            name="build_idx",
            displayName="Build Spatial Index",
            datatype="GPBoolean",
            direction="Output",
            category="Advanced",
            parameterType="Required",
        )
        build_idx.value = True

        smpl = arcpy.Parameter(
            name="smpl",
            displayName="Export Sample",
            datatype="GPBoolean",
            direction="Input",
            category="Advanced",
            parameterType="Optional",
        )
        smpl.value = False

        smpl_cnt = arcpy.Parameter(
            name="smpl_cnt",
            displayName="Sample Count",
            datatype="GPLong",
            direction="Input",
            category="Advanced",
            parameterType="Optional",
            enabled=False,
        )
        smpl_cnt.value = 100

        schema_file_pth = arcpy.Parameter(
            name="schema_file_pth",
            displayName="Schema File",
            datatype="DEFile",
            direction="Input",
            category="Advanced",
            parameterType="Optional",
        )
        schema_file_pth.filter.list = ["csv"]

        param_lst = [
            pqt_pth,
            geom_type,
            x_col,
            y_col,
            h3_col,
            sptl_ref,
            out_fc_pth,
            partition,
            build_idx,
            smpl,
            smpl_cnt,
            schema_file_pth,
            geometry_column,
            output_sptl_ref,
            transformation,
        ]

        return param_lst

    def isLicensed(self):
        return True

    def updateParameters(self, parameters):
        """Modify the values and properties of parameters before internal
        validation is performed.  This method is called whenever a parameter
        has been changed."""

        # unpack the parameters into understandable variable names
        (
            pqt_pth,
            geom_type,
            x_col,
            y_col,
            h3_col,
            sptl_ref,
            out_fc_pth,
            partition,
            build_idx,
            smpl,
            smpl_cnt,
            schema_file_pth,
            geometry_column,
            output_sptl_ref,
            transformation,
        ) = parameters

        # pre-populate the output name
        if pqt_pth.altered and out_fc_pth.value is None:
            fc_name = out_fc_pth.stem
            out_fc_pth.value = str(Path(arcpy.env.currentWorkspace) / fc_name)

        # take actions if parquet path is provided
        if pqt_pth.altered:

            # get a path object
            p_pth = Path(pqt_pth.valueAsText)

            # ensure somewhere under the top level directories, the actual parquet part files are found
            has_part_file = False
            for _ in p_pth.rglob("part-*.parquet"):
                has_part_file = True
                break
            if not has_part_file:
                pqt_pth.setErrorMessage('Cannot locate parquet "part" files.')

            # get a list of available partitions
            partition_vals = get_partition_strings(p_pth)

            if len(partition_vals) == 0:
                # disable the partition parameter if no partitions found and clear out any values
                partition.enabled = False
                partition.value = None
                partition.filter.list = []
            else:
                # enable the partition parameter and populate the filter list
                partition.enabled = True
                partition.filter.list = partition_vals

                # if the current value is not in the list, set to None
                if partition.value not in partition_vals:
                    partition.value = None


        # if a sample is desired, add ability to specify the sample count
        if smpl.value is True and smpl_cnt.value is None:
            smpl_cnt.setErrorMessage("Sample count must be greater than zero.")
        elif smpl.value is True and smpl_cnt.value < 1:
            smpl_cnt.setErrorMessage("Sample count must be greater than zero.")
        elif smpl.altered and smpl.value is True:
            smpl_cnt.enabled = True
        elif smpl.altered and smpl.value is False and smpl_cnt.value is None:
            smpl_cnt.value = 100
        elif smpl.altered and smpl.value is False and smpl_cnt.value < 1:
            smpl_cnt.value = 100
        elif smpl.altered and smpl.value is False:
            smpl_cnt.enabled = False

        # variables to hold defaults
        x_col_value, y_col_value, h3_col_value = None, None, None

        # if an input parquet dataset is provided,
        if pqt_pth.altered:

            #  read the columns to provide options for other columns
            pqt_ds = pq.ParquetDataset(pqt_pth.valueAsText)
            col_lst = pqt_ds.schema.names

            x_col.filter.list = col_lst
            y_col.filter.list = col_lst
            h3_col.filter.list = col_lst

            # search for some logical defaults
            for col in col_lst:
                if col.lower() in ["x", "lon", "longitude"]:
                    x_col_value = col

                # set a default if y, lat, or latitude
                if col.lower() in ["y", "lat", "latitude"]:
                    y_col_value = col

                # set default for h3 if something starts with h3
                if col.lower().startswith("h3"):
                    h3_col_value = col

        # once there is something to work with, ensure correct required columns are present
        if geom_type.altered or pqt_pth.altered:

            # if geometry type modified to coordinates, update input geometry columns for changes
            if geom_type.value == "COORDINATES":
                sptl_ref.enabled = True
                sptl_ref.parameterType = "Optional"

                x_col.parameterType = "Required"
                x_col.enabled = True
                if x_col.value is None:
                    x_col.value = x_col_value

                y_col.parameterType = "Required"
                y_col.enabled = True
                if y_col.value is None:
                    y_col.value = y_col_value

                deactivate_parameter(geometry_column)
                deactivate_parameter(h3_col)

            elif geom_type.value == "H3":
                deactivate_parameter(sptl_ref)

                h3_col.parameterType = "Required"
                h3_col.enabled = True
                if h3_col.value is None:
                    h3_col.value = h3_col_value

                deactivate_parameter(geometry_column)
                deactivate_parameter(x_col)
                deactivate_parameter(y_col)

            else:
                sptl_ref.enabled = True
                sptl_ref.parameterType = "Optional"
                for param in (x_col, y_col, h3_col):
                    deactivate_parameter(param)
                geometry_column.enabled = True
                geometry_column.parameterType = "Optional"
                if pqt_pth.valueAsText:
                    try:
                        geometry_columns = get_geometry_columns(
                            pqt_pth.valueAsText
                        )
                    except (OSError, ValueError) as error:
                        geometry_column.setErrorMessage(str(error))
                    else:
                        geometry_column.filter.list = geometry_columns
                        if geometry_column.valueAsText not in geometry_columns:
                            geometry_column.value = geometry_columns[0]

        # if following convention with schema in a nearby directory, when parquet path is provided, search for schema
        if pqt_pth.altered:

            # get the common parent directory for the parquet dataset
            ds_pth = Path(pqt_pth.valueAsText).parent

            # look to see if the schema has been included
            schm_lst = list(ds_pth.glob("**/schema"))
            if len(schm_lst):
                schm_dir_pth = schm_lst[0]

                # pull out the path file if it can be found
                csv_pth_lst = list(schm_dir_pth.glob("**/part*.csv"))
                if len(csv_pth_lst):
                    csv_pth = csv_pth_lst[0]

                    # populate the schema file path so don't have to hunt for it if using the convention
                    schema_file_pth.value = str(csv_pth)

        return

    def updateMessages(self, parameters):
        """Modify the messages created by internal validation for each tool
        parameter.  This method is called after internal validation."""
        return

    def execute(self, parameters, messages):
        """The source code of the tool."""

        # unpack the parameters
        pqt_pth = parameters[0].valueAsText
        geom_type = parameters[1].valueAsText
        x_col = parameters[2].valueAsText
        y_col = parameters[3].valueAsText
        h3_col = parameters[4].valueAsText
        sptl_ref = parameters[5].value
        out_fc_pth = parameters[6].valueAsText
        partition = parameters[7].valueAsText
        build_idx = parameters[8].value
        smpl = parameters[9].value
        smpl_cnt = parameters[10].valueAsText
        schema_file_pth = parameters[11].valueAsText
        geometry_column = parameters[12].valueAsText
        output_sptl_ref = parameters[13].value
        transformation = parameters[14].valueAsText

        if geom_type == "COORDINATES":
            coordinate_columns = (x_col, y_col)
            selected_geometry_column = None
            selected_h3_column = None
        elif geom_type == "H3":
            coordinate_columns = None
            selected_geometry_column = None
            selected_h3_column = h3_col
        else:
            coordinate_columns = None
            selected_geometry_column = geometry_column or None
            selected_h3_column = None

        sample_count = int(smpl_cnt) if smpl else None
        schema_path = Path(schema_file_pth) if schema_file_pth else None

        parquet_to_features(
            parquet_path=pqt_pth,
            output_feature_class=out_fc_pth,
            schema_file=schema_path,
            geometry_format=geom_type,
            parquet_partitions=partition,
            geometry_column=selected_geometry_column,
            coordinate_columns=coordinate_columns,
            h3_column=selected_h3_column,
            source_spatial_reference=sptl_ref,
            output_spatial_reference=output_sptl_ref,
            transformation=transformation or None,
            sample_count=sample_count,
            build_spatial_index=build_idx,
            overwrite=arcpy.env.overwriteOutput,
        )

        return


class CreateSchemaFile(object):
    def __init__(self):
        self.label = "Create Schema File"
        self.description = "Create a CSV schema file from an existing dataset for parquet imports."
        self.category = "Utilities"

    def getParameterInfo(self):
        input_dataset = arcpy.Parameter(
            name="input_dataset",
            displayName="Input Dataset",
            datatype="DETable",
            direction="Input",
            parameterType="Required",
        )

        schema_file_pth = arcpy.Parameter(
            name="schema_file_pth",
            displayName="Schema File",
            datatype="DEFile",
            direction="Output",
            parameterType="Required",
        )

        return [input_dataset, schema_file_pth]

    def isLicensed(self):
        return True

    def updateParameters(self, parameters):
        return

    def updateMessages(self, parameters):
        return

    def execute(self, parameters, messages):
        input_dataset = parameters[0].valueAsText
        schema_file_pth = parameters[1].valueAsText

        create_schema_file(
            input_dataset=Path(input_dataset),
            output_schema_file=Path(schema_file_pth),
        )
    
