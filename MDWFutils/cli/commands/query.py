#!/usr/bin/env python3
"""Export measurement data from the database."""

import argparse
import sys
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from ..ensemble_utils import get_backend_for_args
from ..formatting import print_table, format_float
from ..writers import (
    get_ensemble_name,
    expand_fields,
    write_data,
    prepare_gauge_obs_data,
    prepare_meson2pt_data,
    prepare_mres_data,
    prepare_omega_data,
    GAUGE_OBS_FIELDS,
    MESON_ORDER,
    MESON_CORRELATORS,
    OMEGA_FIELDS,
)
from ...scanners.meson2pt import make_measurement_type, parse_variant_label, parse_variant_quarks


# =============================================================================
# Field schema definitions (similar to ContextParam for job/input params)
# =============================================================================

@dataclass
class FieldDef:
    """Definition of an exportable field (analogous to ContextParam)."""
    name: str
    help: str
    expands_to: List[str] = field(default_factory=list)
    
    @property
    def is_group(self) -> bool:
        return len(self.expands_to) > 0


# Field schemas for each measurement type
GAUGE_OBS_FIELD_SCHEMA = [
    FieldDef("plaq", "Plaquette average"),
    FieldDef("Q", "Topological charge"),
    FieldDef("sqrt_t0_clov", "sqrt(t0) from clover definition"),
    FieldDef("sqrt_t0_plaq", "sqrt(t0) from plaquette definition"),
    FieldDef("w0_clov", "w0 scale from clover definition"),
    FieldDef("w0_plaq", "w0 scale from plaquette definition"),
]

MRES_FIELD_SCHEMA = [
    FieldDef("light", "Light quark", expands_to=["light_PP", "light_MP"]),
    FieldDef("strange", "Strange quark", expands_to=["strange_PP", "strange_MP"]),
    FieldDef("charm", "Charm quark", expands_to=["charm_PP", "charm_MP"]),
    FieldDef("light_PP", "Light quark PP correlator"),
    FieldDef("light_MP", "Light quark MP (midpoint) correlator"),
    FieldDef("strange_PP", "Strange quark PP correlator"),
    FieldDef("strange_MP", "Strange quark MP correlator"),
    FieldDef("charm_PP", "Charm quark PP correlator"),
    FieldDef("charm_MP", "Charm quark MP correlator"),
]

MESON2PT_FIELD_SCHEMA = [
    FieldDef("pion", "Pion", expands_to=["pion_PP", "pion_AP"]),
    FieldDef("kaon", "Kaon", expands_to=["kaon_PP", "kaon_AP"]),
    FieldDef("eta_s", "Eta_s", expands_to=["eta_s_PP", "eta_s_AP"]),
    FieldDef("D", "D meson", expands_to=["D_PP", "D_AP"]),
    FieldDef("Ds", "Ds meson", expands_to=["Ds_PP", "Ds_AP"]),
    FieldDef("eta_c", "Eta_c", expands_to=["eta_c_PP", "eta_c_AP"]),
    FieldDef("pion_PP", "Pion pseudoscalar-pseudoscalar correlator"),
    FieldDef("pion_AP", "Pion axial-pseudoscalar correlator"),
    FieldDef("kaon_PP", "Kaon PP correlator"),
    FieldDef("kaon_AP", "Kaon AP correlator"),
    FieldDef("eta_s_PP", "Eta_s PP correlator"),
    FieldDef("eta_s_AP", "Eta_s AP correlator"),
    FieldDef("D_PP", "D meson PP correlator"),
    FieldDef("D_AP", "D meson AP correlator"),
    FieldDef("Ds_PP", "Ds meson PP correlator"),
    FieldDef("Ds_AP", "Ds meson AP correlator"),
    FieldDef("eta_c_PP", "Eta_c PP correlator"),
    FieldDef("eta_c_AP", "Eta_c AP correlator"),
]

OMEGA_FIELD_SCHEMA = [
    FieldDef("omega", "Omega baryon (both parities)", expands_to=["omega_pos", "omega_neg"]),
    FieldDef("omega_pos", "Omega positive-parity correlator (real part, Creader 0,0,0,0,0)"),
    FieldDef("omega_neg", "Omega negative-parity correlator (real part, Creader 0,1,0,0,0)"),
]

# Registry mapping measurement type to field schema
FIELD_SCHEMAS = {
    'gauge_obs': GAUGE_OBS_FIELD_SCHEMA,
    'mres': MRES_FIELD_SCHEMA,
    'meson2pt': MESON2PT_FIELD_SCHEMA,
    'omega': OMEGA_FIELD_SCHEMA,
}


# =============================================================================
# Help text generation from field schemas
# =============================================================================

def format_field_schema(schema: List[FieldDef], title: str = "") -> str:
    """Format field schema for --list-fields output."""
    lines = []
    
    if title:
        lines.append(title)
        lines.append("-" * 70)
    
    name_width = max(len(f.name) for f in schema)
    
    groups = [f for f in schema if f.is_group]
    if groups:
        lines.append("  Group fields (expand to multiple correlators):")
        for f in groups:
            name_col = f.name.ljust(name_width)
            expands = ", ".join(f.expands_to)
            lines.append(f"    {name_col}  {f.help} -> [{expands}]")
        lines.append("")
    
    individuals = [f for f in schema if not f.is_group]
    if individuals:
        lines.append("  Individual fields:")
        for f in individuals:
            name_col = f.name.ljust(name_width)
            lines.append(f"    {name_col}  {f.help}")
    
    return "\n".join(lines)


def generate_fields_help(measurement_type: str) -> str:
    """Generate help text for --list-fields for a measurement type."""
    schema = FIELD_SCHEMAS.get(measurement_type, [])
    if not schema:
        return f"No fields defined for {measurement_type}"
    
    title_map = {
        'gauge_obs': "Gauge Observable Fields (scalar values per config)",
        'mres': "Residual Mass Correlator Fields (arrays per config)",
        'meson2pt': "Meson 2pt Correlator Fields (arrays per config)",
        'omega': "Omega Baryon Correlator Fields (arrays per config)",
    }
    title = title_map.get(measurement_type, measurement_type)
    
    return format_field_schema(schema, title)


def generate_brief_fields_list(measurement_type: str) -> str:
    """Generate brief field list for help description."""
    schema = FIELD_SCHEMAS.get(measurement_type, [])
    if not schema:
        return ""
    
    field_names = [f.name for f in schema if not f.is_group]
    groups = [f.name for f in schema if f.is_group]
    
    lines = ["AVAILABLE FIELDS:"]
    if groups:
        lines.append(f"  Groups: {', '.join(groups)}")
    lines.append(f"  Fields: {', '.join(field_names[:6])}")
    if len(field_names) > 6:
        lines.append(f"          ... and {len(field_names) - 6} more")
    lines.append("  Use --list-fields for details")
    
    return "\n".join(lines)


# =============================================================================
# Helper functions
# =============================================================================

def _add_common_arguments(parser: argparse.ArgumentParser) -> None:
    """Add common arguments for export subcommands."""
    parser.add_argument(
        '-e', '--ensemble',
        nargs='+',
        metavar='ENSEMBLE',
        help='Ensemble(s) to export. Can use: ID(s), "all", "PRODUCTION", or "TUNING" (required unless using --list-fields)',
    )
    parser.add_argument(
        '-o', '--output',
        type=Path,
        metavar='FILE',
        help='Output file (.h5, .csv, or .json). Default: print to stdout',
    )
    parser.add_argument(
        '--cfg-range',
        nargs=2,
        type=int,
        metavar=('START', 'END'),
        help='Filter to config range START-END inclusive (overrides thermalization)',
    )
    parser.add_argument(
        '--cfg-inc',
        type=int,
        metavar='N',
        help='Use every Nth config number in range (e.g. 20,40,60,...; use --cfg-range for range)',
    )
    parser.add_argument(
        '--cfg-list',
        nargs='+',
        type=int,
        metavar='CFG',
        dest='cfg_list',
        help='Explicit config numbers (overrides --cfg-range/--cfg-inc). Shell ok: --cfg-list $(seq 0 20 240)',
    )
    parser.add_argument(
        '--fields',
        nargs='+',
        metavar='FIELD',
        help='Select specific fields to export (use --list-fields to see options)',
    )
    parser.add_argument(
        '--list-fields',
        action='store_true',
        help='Show available fields and exit',
    )
    parser.add_argument(
        '--include-pretherm',
        action='store_true',
        help='Include pre-thermalization configs (default: only configs >= configurations.thermalized)',
    )


def _resolve_ensembles(backend, ensemble_args: List[str]) -> List[Dict[str, Any]]:
    """Resolve ensemble arguments to list of (ensemble_id, ensemble_doc) tuples.
    
    Special keywords (only work when used alone):
    - "all": all ensembles
    - "PRODUCTION": all ensembles with status='PRODUCTION'
    - "TUNING": all ensembles with status='TUNING'
    """
    results = []
    
    # Handle special keywords (only when used alone)
    if len(ensemble_args) == 1:
        keyword = ensemble_args[0].upper()
        if keyword == 'ALL':
            all_ensembles = backend.list_ensembles(detailed=True)
            for ens in all_ensembles:
                results.append((ens['ensemble_id'], ens))
            return results
        elif keyword == 'PRODUCTION':
            all_ensembles = backend.list_ensembles(detailed=True)
            for ens in all_ensembles:
                # Check both status field and directory path
                status = ens.get('status', '').upper()
                directory = ens.get('directory', '').upper()
                if status == 'PRODUCTION' or 'ENSEMBLES' in directory:
                    results.append((ens['ensemble_id'], ens))
            return results
        elif keyword == 'TUNING':
            all_ensembles = backend.list_ensembles(detailed=True)
            for ens in all_ensembles:
                # Check both status field and directory path
                status = ens.get('status', '').upper()
                directory = ens.get('directory', '').upper()
                if status == 'TUNING' or 'TUNING' in directory:
                    results.append((ens['ensemble_id'], ens))
            return results
    
    # Handle regular ensemble identifiers (keywords not allowed with multiple values)
    for identifier in ensemble_args:
        keyword = identifier.upper()
        if keyword in ('ALL', 'PRODUCTION', 'TUNING'):
            print(f"WARNING: Keyword '{identifier}' ignored when used with other identifiers. Use alone or use ensemble IDs.", file=sys.stderr)
            continue
        try:
            ens_id, ens = backend.resolve_ensemble_identifier(identifier)
            results.append((ens_id, ens))
        except Exception as e:
            print(f"WARNING: Could not resolve ensemble '{identifier}': {e}", file=sys.stderr)
    
    return results


def _get_config_filter(
    ensemble: Dict[str, Any],
    cfg_range: Optional[tuple],
    include_pretherm: bool,
) -> tuple:
    """Determine config filter range based on thermalization and explicit range."""
    if cfg_range:
        return cfg_range[0], cfg_range[1]
    
    if not include_pretherm:
        cfg = ensemble.get('configurations', {})
        therm_cfg = cfg.get('thermalized')
        if therm_cfg is not None:
            return therm_cfg, None
        else:
            ens_id = ensemble.get('ensemble_id', '?')
            print(f"WARNING: configurations.thermalized not set for ensemble {ens_id}, including all configs",
                  file=sys.stderr)
    
    return None, None


def _sort_by_config_list(measurements: List[Dict], config_list: List[int]) -> List[Dict]:
    """Sort measurements to match the order of config_list (first occurrence). Missing configs omitted."""
    order = {}
    for i, cfg in enumerate(config_list):
        if cfg not in order:
            order[cfg] = i
    return sorted(measurements, key=lambda m: order.get(m["config_number"], len(order)))


def _apply_stride(
    measurements: List[Dict],
    stride: Optional[int],
    range_start: Optional[int] = None,
) -> List[Dict]:
    """Apply stride filter by config number: keep configs at start, start+N, start+2*N, ...
    
    This gives "every Nth config" in the range by config number, not by position in the
    list of measurements. So with data at 20, 40, ..., 220, 240, ..., 600, ... and
    stride=20, range_start=20 you get 20, 40, 60, ..., 220, 240, ... (every 20th config
    number), not every 20th measurement (which would be 20, 220, 600, ...).
    
    range_start: first config in the logical range (from --cfg-range or thermalized).
                 If None, the minimum config_number in measurements is used.
    """
    if not stride or stride <= 1 or not measurements:
        return measurements
    
    if range_start is None:
        range_start = min(m["config_number"] for m in measurements)
    
    return [
        m for m in measurements
        if (m["config_number"] - range_start) % stride == 0
    ]


# =============================================================================
# Base query command with template pattern
# =============================================================================

class BaseQueryCommand(ABC):
    """Base class for query subcommands using template pattern."""
    
    measurement_type: str = ""
    help: str = ""
    
    @abstractmethod
    def prepare_data(self, measurements: List, physics: Dict, fields: Optional[Set]) -> Dict:
        """Prepare measurement data for export."""
        pass
    
    @abstractmethod
    def print_stdout(self, data: Dict, fields: Optional[Set]) -> None:
        """Print data to stdout."""
        pass
    
    def register(self, parser: argparse.ArgumentParser) -> None:
        """Register arguments for this command."""
        _add_common_arguments(parser)
        brief_fields = generate_brief_fields_list(self.measurement_type)
        parser.description = f"""
Export {self.measurement_type} data.

{brief_fields}
"""
    
    def execute(self, args) -> int:
        """Execute the query command."""
        if getattr(args, 'list_fields', False):
            print(generate_fields_help(self.measurement_type))
            return 0
        
        if not args.ensemble:
            print("ERROR: -e/--ensemble is required", file=sys.stderr)
            print("Hint: Use --list-fields to see available fields without an ensemble", file=sys.stderr)
            return 1
        
        backend = get_backend_for_args(args)
        ensembles = _resolve_ensembles(backend, args.ensemble)
        
        if not ensembles:
            print("No ensembles found", file=sys.stderr)
            return 1
        
        fields = expand_fields(args.fields, self.measurement_type) if args.fields else None
        stride = getattr(args, 'cfg_inc', None)
        cfg_list = getattr(args, 'cfg_list', None)
        output_data = {}
        
        for ens_id, ensemble in ensembles:
            if cfg_list is not None:
                measurements = backend.query_measurements(
                    ens_id, self.measurement_type,
                    config_numbers=cfg_list,
                )
                measurements = _sort_by_config_list(measurements, cfg_list)
            else:
                config_start, config_end = _get_config_filter(
                    ensemble, args.cfg_range, args.include_pretherm
                )
                measurements = backend.query_measurements(
                    ens_id, self.measurement_type,
                    config_start=config_start,
                    config_end=config_end,
                )
                measurements = _apply_stride(measurements, stride, config_start)
            
            if not measurements:
                continue
            
            ens_name = get_ensemble_name(ensemble)
            physics = ensemble.get('physics', {})
            data = self.prepare_data(measurements, physics, fields)
            # Include ensemble config_list if available
            config_list = ensemble.get('configurations', {}).get('config_list')
            if config_list:
                data['ensemble_config_list'] = config_list
            output_data[ens_name] = {self.measurement_type: data}
        
        if not output_data:
            print(f"No {self.measurement_type} data found", file=sys.stderr)
            return 0
        
        if args.output:
            write_data(output_data, args.output, self.measurement_type)
            print(f"Wrote {len(output_data)} ensemble(s) to {args.output}")
        else:
            self.print_stdout(output_data, fields)
        
        return 0


# =============================================================================
# Concrete query commands
# =============================================================================

class QueryGaugeObsCommand(BaseQueryCommand):
    """Export gauge observables."""
    
    measurement_type = "gauge_obs"
    help = "Export gauge observables (plaq, Q, t0, w0)"
    
    def prepare_data(self, measurements, physics, fields):
        return prepare_gauge_obs_data(measurements, fields)
    
    def print_stdout(self, data, fields):
        if fields is None:
            fields = set(GAUGE_OBS_FIELDS)
        
        for ens_name, ens_data in data.items():
            gauge_data = ens_data.get('gauge_obs', {})
            cfgs = gauge_data.get('cfgs', [])
            
            print(f"\nGauge observables for {ens_name} ({len(cfgs)} configs)\n")
            
            headers = ['CFG']
            for f in GAUGE_OBS_FIELDS:
                if f in fields and f in gauge_data:
                    headers.append(f.upper())
            
            rows = []
            for i, cfg in enumerate(cfgs):
                row = {'CFG': cfg}
                for f in GAUGE_OBS_FIELDS:
                    if f in fields and f in gauge_data:
                        val = gauge_data[f][i] if i < len(gauge_data[f]) else None
                        row[f.upper()] = format_float(val)
                rows.append(row)
            
            print_table(headers, rows)


class QueryMresCommand(BaseQueryCommand):
    """Export mres correlators."""
    
    measurement_type = "mres"
    help = "Export mres correlators (PP, MP for light/strange/charm)"
    
    def prepare_data(self, measurements, physics, fields):
        return prepare_mres_data(measurements, physics, fields)
    
    def print_stdout(self, data, fields):
        for ens_name, ens_data in data.items():
            mres_data = ens_data.get('mres', {})
            
            for mq_key, quark_data in mres_data.items():
                cfgs = quark_data.get('cfgs', [])
                print(f"\nMres for {ens_name} ({mq_key}): {len(cfgs)} configs")
                
                if cfgs:
                    print(f"  Config range: {min(cfgs)} - {max(cfgs)}")
                    print("  Configs:", ", ".join(str(c) for c in cfgs[:20]))
                    if len(cfgs) > 20:
                        print(f"  ... and {len(cfgs) - 20} more")


class QueryMeson2ptCommand(BaseQueryCommand):
    """Export meson 2pt correlators, including mass-variant folders."""
    
    measurement_type = "meson2pt"
    help = "Export meson 2pt correlators (PP, AP for pion/kaon/eta_s/D/Ds/eta_c)"
    
    def register(self, parser: argparse.ArgumentParser) -> None:
        super().register(parser)
        parser.add_argument(
            '--variant',
            metavar='LABEL',
            default='ensemble',
            help="meson2pt measurement variant: 'ensemble' (default, unmodified "
                 "ensemble masses), 'all', or a mass-variant label like "
                 "'ml0.0004_mc0.1234' or 'ls_ml0.004'",
        )
        parser.add_argument(
            '--content-names',
            action='store_true',
            help="export variants with slot-content names (00='pion' etc.) "
                 "instead of names ordered by quark mass (lightest pair = pion)",
        )
        parser.description += """
VARIANTS: mass-variant folders (meson2pt_ml..._mc...) are stored under
measurement_type 'meson2pt_ml..._mc...'. Default exports only the plain
meson2pt/ folder (unmodified ensemble masses).
"""
    
    def prepare_data(self, measurements, physics, fields, rank_names=False):
        return prepare_meson2pt_data(measurements, physics, fields, rank_names=rank_names)
    
    def _resolve_types(self, backend, ens_id, variant):
        """Resolve the measurement types to export, or None for an invalid label."""
        if variant == 'ensemble':
            return ["meson2pt"]
        if variant == 'all':
            types = [
                t for t in backend.list_measurement_types(ens_id)
                if t == 'meson2pt' or t.startswith('meson2pt_')
            ]
            return ['meson2pt'] + sorted(t for t in types if t != 'meson2pt')
        overrides = parse_variant_label(f"meson2pt_{variant}")
        quarks = parse_variant_quarks(f"meson2pt_{variant}")
        if overrides is None or quarks is None:
            return None
        return [make_measurement_type(overrides, quarks)]
    
    def execute(self, args) -> int:
        """Execute the meson2pt query with variant selection."""
        if getattr(args, 'list_fields', False):
            print(generate_fields_help(self.measurement_type))
            return 0
        
        if not args.ensemble:
            print("ERROR: -e/--ensemble is required", file=sys.stderr)
            print("Hint: Use --list-fields to see available fields without an ensemble", file=sys.stderr)
            return 1
        
        backend = get_backend_for_args(args)
        ensembles = _resolve_ensembles(backend, args.ensemble)
        
        if not ensembles:
            print("No ensembles found", file=sys.stderr)
            return 1
        
        variant = getattr(args, 'variant', 'ensemble')
        fields = expand_fields(args.fields, self.measurement_type) if args.fields else None
        stride = getattr(args, 'cfg_inc', None)
        cfg_list = getattr(args, 'cfg_list', None)
        output_data = {}

        for ens_id, ensemble in ensembles:
            mtypes = self._resolve_types(backend, ens_id, variant)
            if mtypes is None:
                print(f"ERROR: invalid --variant label '{variant}'; expected e.g. ml0.0004_mc0.1234", file=sys.stderr)
                return 1
            
            ens_name = get_ensemble_name(ensemble)
            physics = ensemble.get('physics', {})
            ens_data = {}
            
            for mtype in mtypes:
                if cfg_list is not None:
                    measurements = backend.query_measurements(
                        ens_id, mtype,
                        config_numbers=cfg_list,
                    )
                    measurements = _sort_by_config_list(measurements, cfg_list)
                else:
                    config_start, config_end = _get_config_filter(
                        ensemble, args.cfg_range, args.include_pretherm
                    )
                    measurements = backend.query_measurements(
                        ens_id, mtype,
                        config_start=config_start,
                        config_end=config_end,
                    )
                    measurements = _apply_stride(measurements, stride, config_start)
                
                if not measurements:
                    continue
                
                rank_names = mtype != 'meson2pt' and not args.content_names
                data = self.prepare_data(measurements, physics, fields, rank_names=rank_names)
                config_list = ensemble.get('configurations', {}).get('config_list')
                if config_list:
                    data['ensemble_config_list'] = config_list
                ens_data[mtype] = data
            
            if ens_data:
                output_data[ens_name] = ens_data
        
        if not output_data:
            print(f"No {self.measurement_type} data found", file=sys.stderr)
            return 0
        
        if args.output:
            write_data(output_data, args.output, self.measurement_type)
            print(f"Wrote {len(output_data)} ensemble(s) to {args.output}")
        else:
            self.print_stdout(output_data, fields)
        
        return 0
    
    def print_stdout(self, data, fields):
        for ens_name, ens_data in data.items():
            mtypes = sorted(
                k for k in ens_data
                if k == 'meson2pt' or k.startswith('meson2pt_')
            )
            if 'meson2pt' in mtypes:
                mtypes.remove('meson2pt')
                mtypes.insert(0, 'meson2pt')
            
            for mtype in mtypes:
                meson_data = ens_data[mtype]
                cfgs = meson_data.get('cfgs', [])
                
                mesons_present = []
                for m in MESON_ORDER:
                    if any(f"{m}_{c}" in meson_data for c in MESON_CORRELATORS):
                        mesons_present.append(m)
                
                print(f"\nMeson 2pt for {ens_name} [{mtype}]: {len(cfgs)} configs")
                if meson_data.get('masses'):
                    mm = meson_data['masses']
                    print(f"  Masses: ml={mm.get('ml')} ms={mm.get('ms')} mc={mm.get('mc')}")
                print(f"  Mesons: {', '.join(mesons_present)}")
                
                if cfgs:
                    print(f"  Config range: {min(cfgs)} - {max(cfgs)}")
                    print("  Configs:", ", ".join(str(c) for c in cfgs[:20]))
                    if len(cfgs) > 20:
                        print(f"  ... and {len(cfgs) - 20} more")


class QueryOmegaCommand(BaseQueryCommand):
    """Export Omega baryon correlators."""

    measurement_type = "omega"
    help = "Export Omega baryon correlators (omega_pos, omega_neg)"

    def register(self, parser: argparse.ArgumentParser) -> None:
        super().register(parser)
        parser.description += """
HDF5 LAYOUT:
  /{ensemble}/omega/cfgs, omega_pos, omega_neg (and config_list when available)
  Each correlator dataset includes 'parity' and 'creader_indices' attributes.

EXAMPLES:
  mdwf_db query omega -e 5                    # Print config summary to stdout
  mdwf_db query omega -e 5 -o omega.h5        # Export both parities to HDF5
  mdwf_db query omega -e 5 --fields omega_pos # Export positive parity only
  mdwf_db query omega -e 5 -o omega.csv       # Export CSV (cfg, t, omega_pos, omega_neg)
  mdwf_db query omega --list-fields           # Show available fields
"""

    def prepare_data(self, measurements, physics, fields):
        return prepare_omega_data(measurements, fields)

    def print_stdout(self, data, fields):
        for ens_name, ens_data in data.items():
            omega_data = ens_data.get('omega', {})
            cfgs = omega_data.get('cfgs', [])
            channels = [f for f in OMEGA_FIELDS if f in omega_data]
            print(f"\nOmega for {ens_name}: {len(cfgs)} configs")
            if channels:
                print(f"  Channels: {', '.join(channels)}")
            if cfgs:
                print(f"  Config range: {min(cfgs)} - {max(cfgs)}")
                print("  Configs:", ", ".join(str(c) for c in cfgs[:20]))
                if len(cfgs) > 20:
                    print(f"  ... and {len(cfgs) - 20} more")


# =============================================================================
# Query All command
# =============================================================================

class QueryAllCommand:
    """Export all measurement types."""
    
    help = "Export all measurement types (gauge_obs, mres, meson2pt, omega)"
    
    def register(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            '-e', '--ensemble',
            nargs='+',
            metavar='ENSEMBLE',
            help='Ensemble(s) to export. Can use: ID(s), "all", "PRODUCTION", or "TUNING" (required unless using --list-fields)',
        )
        parser.add_argument(
            '-o', '--output',
            type=Path,
            metavar='FILE',
            help='Output file (.h5, .csv, or .json) - required for export',
        )
        parser.add_argument(
            '--cfg-range',
            nargs=2,
            type=int,
            metavar=('START', 'END'),
            help='Filter to config range START-END inclusive',
        )
        parser.add_argument(
            '--cfg-inc',
            type=int,
            metavar='N',
            help='Use every Nth config number in range (use --cfg-range for range)',
        )
        parser.add_argument(
            '--cfg-list',
            nargs='+',
            type=int,
            metavar='CFG',
            dest='cfg_list',
            help='Explicit config numbers. Shell ok: --cfg-list $(seq 0 20 240)',
        )
        parser.add_argument(
            '--include-pretherm',
            action='store_true',
            help='Include pre-thermalization configs',
        )
        parser.add_argument(
            '--list-fields',
            action='store_true',
            help='Show available fields for all measurement types',
        )
        parser.description = """
Export all measurement types to a single file.

Use --list-fields to see available fields for each measurement type.

EXAMPLES:
  mdwf_db query all -e 5 -o ensemble5.h5           # Single ensemble
  mdwf_db query all -e 1 3 5 -o subset.h5          # Multiple ensembles
  mdwf_db query all -e all -o everything.h5        # All ensembles
  mdwf_db query all -e PRODUCTION -o prod.h5       # All PRODUCTION ensembles
  mdwf_db query all -e TUNING -o tuning.h5         # All TUNING ensembles
  mdwf_db query all -e 5 --cfg-inc 10 -o s.h5   # Every 10th config
  mdwf_db query all -e 5 --cfg-list 0 20 40 60 -o subset.h5  # Explicit configs
  mdwf_db query all --list-fields                  # Show all available fields
"""
    
    def execute(self, args) -> int:
        if getattr(args, 'list_fields', False):
            for mtype in ['gauge_obs', 'mres', 'meson2pt', 'omega']:
                print(generate_fields_help(mtype))
                print()
            return 0
        
        if not args.ensemble:
            print("ERROR: -e/--ensemble is required for export", file=sys.stderr)
            return 1
        if not args.output:
            print("ERROR: -o/--output is required for 'query all'", file=sys.stderr)
            return 1
        
        backend = get_backend_for_args(args)
        ensembles = _resolve_ensembles(backend, args.ensemble)
        
        if not ensembles:
            print("No ensembles found", file=sys.stderr)
            return 1
        
        stride = getattr(args, 'cfg_inc', None)
        cfg_list = getattr(args, 'cfg_list', None)
        output_data = {}
        
        for ens_id, ensemble in ensembles:
            physics = ensemble.get('physics', {})
            ens_name = get_ensemble_name(ensemble)
            ens_data = {}
            if cfg_list is None:
                config_start, config_end = _get_config_filter(
                    ensemble, args.cfg_range, args.include_pretherm
                )
            
            if cfg_list is not None:
                measurements = backend.query_measurements(
                    ens_id, 'gauge_obs', config_numbers=cfg_list,
                )
                measurements = _sort_by_config_list(measurements, cfg_list)
            else:
                measurements = backend.query_measurements(
                    ens_id, 'gauge_obs',
                    config_start=config_start,
                    config_end=config_end,
                )
                measurements = _apply_stride(measurements, stride, config_start)
            if measurements:
                ens_data['gauge_obs'] = prepare_gauge_obs_data(measurements)
            
            if cfg_list is not None:
                measurements = backend.query_measurements(
                    ens_id, 'mres', config_numbers=cfg_list,
                )
                measurements = _sort_by_config_list(measurements, cfg_list)
            else:
                measurements = backend.query_measurements(
                    ens_id, 'mres',
                    config_start=config_start,
                    config_end=config_end,
                )
                measurements = _apply_stride(measurements, stride, config_start)
            if measurements:
                ens_data['mres'] = prepare_mres_data(measurements, physics)
            
            if cfg_list is not None:
                measurements = backend.query_measurements(
                    ens_id, 'meson2pt', config_numbers=cfg_list,
                )
                measurements = _sort_by_config_list(measurements, cfg_list)
            else:
                measurements = backend.query_measurements(
                    ens_id, 'meson2pt',
                    config_start=config_start,
                    config_end=config_end,
                )
                measurements = _apply_stride(measurements, stride, config_start)
            if measurements:
                meson_data = prepare_meson2pt_data(measurements, physics)
                # Include ensemble config_list if available
                config_list = ensemble.get('configurations', {}).get('config_list')
                if config_list:
                    meson_data['ensemble_config_list'] = config_list
                ens_data['meson2pt'] = meson_data

            if cfg_list is not None:
                measurements = backend.query_measurements(
                    ens_id, 'omega', config_numbers=cfg_list,
                )
                measurements = _sort_by_config_list(measurements, cfg_list)
            else:
                measurements = backend.query_measurements(
                    ens_id, 'omega',
                    config_start=config_start,
                    config_end=config_end,
                )
                measurements = _apply_stride(measurements, stride, config_start)
            if measurements:
                omega_data = prepare_omega_data(measurements)
                config_list = ensemble.get('configurations', {}).get('config_list')
                if config_list:
                    omega_data['ensemble_config_list'] = config_list
                ens_data['omega'] = omega_data

            if ens_data:
                output_data[ens_name] = ens_data
        
        if not output_data:
            print("No data found", file=sys.stderr)
            return 0
        
        write_data(output_data, args.output, 'all')
        print(f"Wrote {len(output_data)} ensemble(s) to {args.output}")
        return 0


# =============================================================================
# Command registration
# =============================================================================

class QueryCommand:
    """Container for query subcommands."""
    
    name = "query"
    help = "Export measurement data from the database"
    
    def __init__(self):
        self.commands = {
            "gauge_obs": QueryGaugeObsCommand(),
            "mres": QueryMresCommand(),
            "meson2pt": QueryMeson2ptCommand(),
            "omega": QueryOmegaCommand(),
            "all": QueryAllCommand(),
        }
    
    def register(self, subparsers: argparse._SubParsersAction) -> None:
        """Register the query command and its subcommands."""
        parser = subparsers.add_parser(
            self.name,
            help=self.help,
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""Export measurement data from the database.

EXAMPLES:
  mdwf_db query gauge_obs -e 5              # Export to stdout
  mdwf_db query gauge_obs -e 5 -o data.h5   # Export to HDF5
  mdwf_db query meson2pt -e 5 --fields pion # Pion correlators only
  mdwf_db query omega -e 5 -o omega.h5      # Omega baryon correlators to HDF5
  mdwf_db query all -e 5 -o ensemble5.h5    # All data for ensemble 5
  mdwf_db query all -e all -o all.h5        # All ensembles
  mdwf_db query all -e PRODUCTION -o prod.h5  # All PRODUCTION ensembles
  mdwf_db query all -e TUNING -o tuning.h5    # All TUNING ensembles
  mdwf_db query gauge_obs -e 5 --cfg-inc 10  # Every 10th config number
  mdwf_db query meson2pt -e a05m364 --cfg-range 0 240 --cfg-inc 20  # Configs 0,20,...,240
  mdwf_db query meson2pt -e 5 --cfg-list 20 40 100 500  # Explicit config list
  mdwf_db query meson2pt -e 5 --cfg-list $(seq 0 20 240) -o out.h5  # Every 20 from 0 to 240
  mdwf_db query meson2pt -e 5 --variant ml0.0004_mc0.1234 -o v.h5   # mass-variant export
  mdwf_db query meson2pt -e 5 --variant all --content-names -o all.h5
  mdwf_db query gauge_obs --list-fields     # Show available fields
""",
        )
        # Add dummy -e argument at parent level so argparse doesn't confuse it with subcommand
        parser.add_argument('-e', '--ensemble', nargs='*', help=argparse.SUPPRESS)
        parser.set_defaults(func=self._no_subcommand)
        variants = parser.add_subparsers(dest="variant")
        
        for variant, command in self.commands.items():
            variant_parser = variants.add_parser(
                variant,
                help=command.help,
                formatter_class=argparse.RawDescriptionHelpFormatter,
            )
            command.register(variant_parser)
            variant_parser.set_defaults(func=command.execute)
    
    def _no_subcommand(self, args) -> int:
        """Called when no subcommand is specified."""
        print("ERROR: query requires a subcommand: gauge_obs, mres, meson2pt, omega, or all")
        print()
        print("Examples:")
        print("  mdwf_db query gauge_obs -e 5")
        print("  mdwf_db query mres -e 5 -o data.h5")
        print("  mdwf_db query all -e 5")
        print()
        print("Run 'mdwf_db query --help' for more information.")
        return 1


def register(subparsers: argparse._SubParsersAction) -> None:
    """Register the query command."""
    QueryCommand().register(subparsers)
