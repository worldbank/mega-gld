import io
import base64
import yaml
import pandas as pd
import streamlit as st
from pathlib import Path
from PIL import Image
from st_aggrid import AgGrid, GridOptionsBuilder, GridUpdateMode, ColumnsAutoSizeMode
from queries import QueryService
from dotenv import load_dotenv

load_dotenv()

# Load icon for page config and header button
icon = Image.open(Path(__file__).parent / "gld_icon.png")
with open(Path(__file__).parent / "gld_icon.png", "rb") as f:
    gld_icon_b64 = base64.b64encode(f.read()).decode()

st.set_page_config(
    page_title="GLD Survey Platform (Beta Version)",
    page_icon=icon,
    layout="wide"
)

st.markdown("""
<style>
    .gld-header {
        background: #003366;
        color: white;
        padding: 14px 24px;
        border-radius: 4px;
        margin-bottom: 16px;
    }
    .gld-header h1 { font-size: 22px; font-weight: bold; margin: 0; }
    .gld-header p  { font-size: 13px; opacity: 0.85; margin: 4px 0 0 0; }

    .stTabs [data-baseweb="tab-list"] {
        background-color: #dce3ed;
        border-bottom: 3px solid #003366;
        gap: 0px;
    }
    .stTabs [data-baseweb="tab"] { color: #111111; font-size: 13px; padding: 10px 20px; }
    .stTabs [aria-selected="true"] {
        background-color: white;
        color: #003366;
        font-weight: bold;
        border-bottom: 3px solid white;
    }

    .ag-header-cell { color: #000000 !important; }
    .ag-header-group-cell { color: #000000 !important; font-weight: bold; }
    .ag-header-cell-text { color: #000000 !important; }
    .ag-header-group-cell-label { color: #000000 !important; }
    .ag-cell { color: #000000 !important; }
    .ag-cell-value { color: #000000 !important; }
    .ag-row { color: #000000 !important; }
    .ag-row-even  { background-color: #f8f9fb !important; color: #000000 !important; }
    .ag-row-odd   { background-color: #ffffff !important; color: #000000 !important; }
    .ag-row-hover { background-color: #eef4ff !important; }

    .block-container {
        padding-top: 1rem !important;
        padding-left: 1rem !important;
        padding-right: 1rem !important;
        max-width: 100% !important;
    }

    .stCaption p { color: #333333 !important; }
    .stAlert p   { color: #111111 !important; }

    div[data-testid="stDownloadButton"] button {
        font-size: 12px;
        padding: 0px 6px;
        height: auto;
        line-height: 1.4;
        min-height: 0px;
        background: none;
        border: none;
        color: #555555;
        box-shadow: none;
        text-decoration: underline;
        cursor: pointer;
    }
</style>
""", unsafe_allow_html=True)

st.markdown(f"""
<div class="gld-header" style="display: flex; justify-content: space-between; align-items: center;">
    <div style="flex: 1;">
        <h1>GLD Survey Platform (Beta Version)</h1>
        <p style="font-size: 15px; margin: 2px 0 4px 0;">A country and year level overview of variable availability in the Global Labor Database.</p>
        <p style="font-size: 12px; opacity: 0.85; margin: 0; font-style: italic;">(Each cell shows whether a variable is available for that country and survey year. Click on any column header to sort. Scroll left and right to explore all variables. Hover over a column header for more information.)</p>
    </div>
    <div style="display: flex; flex-direction: column; gap: 6px; align-items: flex-end; margin-left: 24px; width: 160px;">
        <a href="https://worldbankgroup.sharepoint.com/sites/gld" target="_blank" style="background-color: white; color: #003366; padding: 6px 12px; border-radius: 4px; font-size: 12px; font-weight: bold; text-decoration: none; white-space: nowrap; display: block; text-align: center; box-sizing: border-box; width: 100%;">
            <img src="data:image/png;base64,{gld_icon_b64}" width="16" height="16" style="vertical-align: middle; margin-right: 4px;">
            GLD Home (Internal)
        </a>
        <a href="https://worldbank.github.io/gld/README.html" target="_blank" style="background-color: #f0f0f0; color: #003366; padding: 6px 12px; border-radius: 4px; font-size: 12px; font-weight: bold; text-decoration: none; white-space: nowrap; display: block; text-align: center; box-sizing: border-box; width: 100%;">
            <svg xmlns="http://www.w3.org/2000/svg" width="13" height="13" viewBox="0 0 16 16" fill="#003366" style="vertical-align: middle; margin-right: 4px;">
                <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/>
            </svg>
            GLD Home (External)
        </a>
        <a href="https://github.com/worldbank/gld/blob/main/Support/A%20-%20Guides%20and%20Documentation/GLD_Dictionary_v01.xlsx" target="_blank" style="background-color: #f0f0f0; color: #003366; padding: 6px 12px; border-radius: 4px; font-size: 12px; font-weight: bold; text-decoration: none; white-space: nowrap; display: block; text-align: center; box-sizing: border-box; width: 100%;">
            📖 GLD Dictionary
        </a>
    </div>
</div>
""", unsafe_allow_html=True)


CATEGORICAL_TOOLTIPS = {
    "urban":               "Categories: 0 = Rural, 1 = Urban",
    "male":                "Categories: 0 = Female, 1 = Male",
    "relationharm":        "Categories: 1 = Head of household, 2 = Spouse, 3 = Children, 4 = Parents, 5 = Other relatives, 6 = Other and non-relatives",
    "marital":             "Categories: 1 = Married, 2 = Never Married, 3 = Living together, 4 = Divorced/Separated, 5 = Widowed",
    "eye_dsablty":         "Categories: 1 = No difficulty, 2 = Some difficulty, 3 = A lot of difficulty, 4 = Cannot do at all",
    "hear_dsablty":        "Categories: 1 = No difficulty, 2 = Some difficulty, 3 = A lot of difficulty, 4 = Cannot do at all",
    "walk_dsablty":        "Categories: 1 = No difficulty, 2 = Some difficulty, 3 = A lot of difficulty, 4 = Cannot do at all",
    "conc_dsord":          "Categories: 1 = No difficulty, 2 = Some difficulty, 3 = A lot of difficulty, 4 = Cannot do at all",
    "slfcre_dsablty":      "Categories: 1 = No difficulty, 2 = Some difficulty, 3 = A lot of difficulty, 4 = Cannot do at all",
    "comm_dsablty":        "Categories: 1 = No difficulty, 2 = Some difficulty, 3 = A lot of difficulty, 4 = Cannot do at all",
    "migrated_binary":     "Categories: 0 = No, 1 = Yes",
    "migrated_from_urban": "Categories: 0 = Rural, 1 = Urban",
    "migrated_from_cat":   "Categories: 1 = From same admin3 area, 2 = From same admin2 area, 3 = From same admin1 area, 4 = From other admin1 area, 5 = From other country, 6 = Within country admin unknown, 7 = Wholly unknown",
    "migrated_reason":     "Categories: 1 = Family reasons, 2 = Educational reasons, 3 = Employment, 4 = Forced, 5 = Other reasons",
    "school":              "Categories: 0 = No, 1 = Yes",
    "literacy":            "Categories: 0 = No, 1 = Yes",
    "educat7":             "Categories: 1 = No education, 2 = Primary incomplete, 3 = Primary complete, 4 = Secondary incomplete, 5 = Secondary complete, 6 = Higher than secondary but not university, 7 = University incomplete or complete",
    "educat5":             "Categories: 1 = No education, 2 = Primary incomplete, 3 = Primary complete but secondary incomplete, 4 = Secondary complete, 5 = Some tertiary/post-secondary",
    "educat4":             "Categories: 1 = No education, 2 = Primary, 3 = Secondary, 4 = Post-secondary",
    "vocational":          "Categories: 0 = No, 1 = Yes",
    "vocational_type":     "Categories: 1 = Inside Enterprise, 2 = External",
    "vocational_financed": "Categories: 1 = Employer, 2 = Government, 3 = Mixed Employer/Government, 4 = Own funds, 5 = Other",
    "lstatus":             "Categories: 1 = Employed, 2 = Unemployed, 3 = Non-LF",
    "lstatus_year":        "Categories: 1 = Employed, 2 = Unemployed, 3 = Non-LF",
    "potential_lf":        "Categories: 0 = No, 1 = Yes",
    "potential_lf_year":   "Categories: 0 = No, 1 = Yes",
    "underemployment":     "Categories: 0 = No, 1 = Yes",
    "underemployment_year":"Categories: 0 = No, 1 = Yes",
    "nlfreason":           "Categories: 1 = Student, 2 = Housekeeper, 3 = Retired, 4 = Disabled, 5 = Other",
    "nlfreason_year":      "Categories: 1 = Student, 2 = Housekeeper, 3 = Retired, 4 = Disabled, 5 = Other",
    "empstat":             "Categories: 1 = Paid employee, 2 = Non-paid employee, 3 = Employer, 4 = Self-employed, 5 = Other",
    "empstat_2":           "Categories: 1 = Paid employee, 2 = Non-paid employee, 3 = Employer, 4 = Self-employed, 5 = Other",
    "empstat_year":        "Categories: 1 = Paid employee, 2 = Non-paid employee, 3 = Employer, 4 = Self-employed, 5 = Other",
    "empstat_2_year":      "Categories: 1 = Paid employee, 2 = Non-paid employee, 3 = Employer, 4 = Self-employed, 5 = Other",
    "ocusec":              "Categories: 1 = Public Sector/Central Government/Army, 2 = Private/NGO, 3 = State owned, 4 = Public or State-owned (cannot distinguish)",
    "ocusec_2":            "Categories: 1 = Public Sector/Central Government/Army, 2 = Private/NGO, 3 = State owned, 4 = Public or State-owned (cannot distinguish)",
    "ocusec_year":         "Categories: 1 = Public Sector/Central Government/Army, 2 = Private/NGO, 3 = State owned, 4 = Public or State-owned (cannot distinguish)",
    "industrycat10":       "Categories: 1 = Agriculture, 2 = Mining, 3 = Manufacturing, 4 = Public utilities, 5 = Construction, 6 = Commerce, 7 = Transport and Communications, 8 = Financial and Business Services, 9 = Public Administration, 10 = Other Services",
    "industrycat10_2":     "Categories: 1 = Agriculture, 2 = Mining, 3 = Manufacturing, 4 = Public utilities, 5 = Construction, 6 = Commerce, 7 = Transport and Communications, 8 = Financial and Business Services, 9 = Public Administration, 10 = Other Services",
    "industrycat10_year":  "Categories: 1 = Agriculture, 2 = Mining, 3 = Manufacturing, 4 = Public utilities, 5 = Construction, 6 = Commerce, 7 = Transport and Communications, 8 = Financial and Business Services, 9 = Public Administration, 10 = Other Services",
    "industrycat10_2_year":"Categories: 1 = Agriculture, 2 = Mining, 3 = Manufacturing, 4 = Public utilities, 5 = Construction, 6 = Commerce, 7 = Transport and Communications, 8 = Financial and Business Services, 9 = Public Administration, 10 = Other Services",
    "industrycat4":        "Categories: 1 = Agriculture, 2 = Industry, 3 = Services, 4 = Other",
    "industrycat4_2":      "Categories: 1 = Agriculture, 2 = Industry, 3 = Services, 4 = Other",
    "industrycat4_year":   "Categories: 1 = Agriculture, 2 = Industry, 3 = Services, 4 = Other",
    "industrycat4_2_year": "Categories: 1 = Agriculture, 2 = Industry, 3 = Services, 4 = Other",
    "occup":               "Categories: 1 = Managers, 2 = Professionals, 3 = Technicians, 4 = Clerks, 5 = Service and market sales workers, 6 = Skilled agricultural, 7 = Craft workers, 8 = Machine operators, 9 = Elementary occupations, 10 = Armed forces, 99 = Others",
    "occup_2":             "Categories: 1 = Managers, 2 = Professionals, 3 = Technicians, 4 = Clerks, 5 = Service and market sales workers, 6 = Skilled agricultural, 7 = Craft workers, 8 = Machine operators, 9 = Elementary occupations, 10 = Armed forces, 99 = Others",
    "occup_year":          "Categories: 1 = Managers, 2 = Professionals, 3 = Technicians, 4 = Clerks, 5 = Service and market sales workers, 6 = Skilled agricultural, 7 = Craft workers, 8 = Machine operators, 9 = Elementary occupations, 10 = Armed forces, 99 = Others",
    "occup_2_year":        "Categories: 1 = Managers, 2 = Professionals, 3 = Technicians, 4 = Clerks, 5 = Service and market sales workers, 6 = Skilled agricultural, 7 = Craft workers, 8 = Machine operators, 9 = Elementary occupations, 10 = Armed forces, 99 = Others",
    "occup_skill":         "Categories: 1 = Low skill, 2 = Medium skill, 3 = High skill",
    "occup_skill_2":       "Categories: 1 = Low skill, 2 = Medium skill, 3 = High skill",
    "occup_skill_year":    "Categories: 1 = Low skill, 2 = Medium skill, 3 = High skill",
    "occup_skill_2_year":  "Categories: 1 = Low skill, 2 = Medium skill, 3 = High skill",
    "unitwage":            "Categories: 1 = Daily, 2 = Weekly, 3 = Every two weeks, 4 = Bimonthly, 5 = Monthly, 6 = Trimester, 7 = Biannual, 8 = Annually, 9 = Hourly, 10 = Other",
    "unitwage_2":          "Categories: 1 = Daily, 2 = Weekly, 3 = Every two weeks, 4 = Bimonthly, 5 = Monthly, 6 = Trimester, 7 = Biannual, 8 = Annually, 9 = Hourly, 10 = Other",
    "unitwage_year":       "Categories: 1 = Daily, 2 = Weekly, 3 = Every two weeks, 4 = Bimonthly, 5 = Monthly, 6 = Trimester, 7 = Biannual, 8 = Annually, 9 = Hourly, 10 = Other",
    "unitwage_2_year":     "Categories: 1 = Daily, 2 = Weekly, 3 = Every two weeks, 4 = Bimonthly, 5 = Monthly, 6 = Trimester, 7 = Biannual, 8 = Annually, 9 = Hourly, 10 = Other",
    "contract":            "Categories: 0 = Without contract, 1 = With contract",
    "contract_year":       "Categories: 0 = Without contract, 1 = With contract",
    "healthins":           "Categories: 0 = Without health insurance, 1 = With health insurance",
    "healthins_year":      "Categories: 0 = Without health insurance, 1 = With health insurance",
    "socialsec":           "Categories: 0 = Without social security, 1 = With social security",
    "socialsec_year":      "Categories: 0 = Without social security, 1 = With social security",
    "union":               "Categories: 0 = Not union member, 1 = Union member",
    "union_year":          "Categories: 0 = Not union member, 1 = Union member",
    "firmsize_l":          "Lower bound",
    "firmsize_u":          "Upper bound",
    "firmsize_l_2":        "Lower bound",
    "firmsize_u_2":        "Upper bound",
    "wage_no_compen":      "Wage payment excl.benefits such as bonuses, allowances, and other compensation",
}

AIOE_TAB_ID = "aioe"
AIOE_COL_WIDTHS = {
    "isco_version": 130,
    "isco_depth":   130,
    "aioe_all":     130,
}

@st.cache_data(ttl=3600, show_spinner=False)
def load_data():
    qs = QueryService.get_instance()
    return qs.get_gld_variable_coverage()

@st.cache_data
def load_tabs():
    return yaml.safe_load((Path(__file__).parent / "tabs.yaml").read_text(encoding="utf-8"))

with st.spinner("Loading survey data - this may take a few moments..."):
    df = load_data()
    qs = QueryService.get_instance()
    aioe_flag = qs.get_aioe_coverage_flag()
    df["survey_year"]   = df["survey_year"].astype(str)
    df["country_upper"] = df["country"].str.upper()
    df["survey_upper"]  = df["survey"].str.upper()
    aioe_flag["survey_year"] = aioe_flag["survey_year"].astype(str)
    aioe_flag["country"] = aioe_flag["country"].str.upper()
    aioe_flag["survey"]  = aioe_flag["survey"].str.upper()
    df = df.merge(
        aioe_flag[["country", "survey_year", "survey", "aioe_all"]].rename(
            columns={"country": "country_upper", "survey": "survey_upper"}
        ),
        on=["country_upper", "survey_year", "survey_upper"],
        how="left"
    )
    df.drop(columns=["country_upper", "survey_upper"], inplace=True)
    df["aioe_all"] = df["aioe_all"].fillna("")
    if "quarter" not in df.columns:
        df["quarter"] = ""
    df["quarter"] = df["quarter"].fillna("")

TABS = load_tabs()

def preprocess(df):
    df = df.copy()

    def collapse_depth(row):
        if row.get("isco_likely_4digit") == "Yes":
            return "4-digit"
        elif row.get("isco_likely_3digit") == "Yes":
            return "3-digit"
        elif row.get("isco_likely_2digit") == "Yes":
            return "2-digit"
        elif row.get("isco_present") == "X":
            return "Unknown"
        else:
            return ""

    df["isco_depth"] = df.apply(collapse_depth, axis=1)

    def collapse_isic_depth(row):
        if row.get("isic_likely_section") == "Yes":
            return "Section"
        elif row.get("isic_likely_4digit") == "Yes":
            return "4-digit"
        elif row.get("isic_likely_3digit") == "Yes":
            return "3-digit"
        elif row.get("isic_likely_2digit") == "Yes":
            return "2-digit"
        elif row.get("isic_present") == "X":
            return "Unknown"
        else:
            return ""

    df["isic_depth"] = df.apply(collapse_isic_depth, axis=1)

    for col in df.columns:
        if col in ["country", "survey_year", "quarter", "harmonization", "isco_depth", "isic_depth"]:

            continue
        elif col == "isco_version":
            df[col] = df[col].apply(
                lambda v: "·" if (v is None or (isinstance(v, float) and pd.isna(v)) or v == "")
                else str(v).replace("_", "-").upper()
            )
        else:
            df[col] = df[col].apply(
                lambda v: "✓" if v == "X" else (
                    "·" if (v is None or (isinstance(v, float) and pd.isna(v)) or v == "")
                    else str(v)
                )
            )
    return df

df_display = preprocess(df)
countries = sorted(df["country"].dropna().unique().tolist())

tab_objects = st.tabs([t["label"] for t in TABS])

for tab_ui, tab_data in zip(tab_objects, TABS):
    with tab_ui:

        if tab_data.get("note2"):
            st.warning(tab_data["note2"])

        if tab_data.get("note"):
            st.info(tab_data["note"])

        col1, col2 = st.columns([2, 1])
        with col1:
            country_filter = st.multiselect(
                "Country",
                options=countries,
                default=[],
                placeholder="All countries",
                key=f"country_{tab_data['id']}"
            )
        with col2:
            search = st.text_input(
                "Year",
                placeholder="Filter by year...",
                key=f"search_{tab_data['id']}"
            )

        filtered = df_display.copy()
        if search:
            mask = filtered["survey_year"].astype(str).str.contains(search, na=False)
            filtered = filtered[mask]
        if country_filter:
            filtered = filtered[filtered["country"].isin(country_filter)]

        # Build tab columns — country, year, quarter are always included as base identifiers
        tab_vars = ["country", "survey_year", "quarter", "harmonization"] + [
            c["var"] for g in tab_data["groups"] for c in g["cols"]
        ]
        tab_vars = [v for v in tab_vars if v in filtered.columns]
        tab_df = filtered[tab_vars].reset_index(drop=True)

        # Survey count and download button on same row
        n = len(filtered)

        excel_buf = io.BytesIO()
        tab_df.to_excel(excel_buf, index=False, engine="openpyxl")
        excel_buf.seek(0)

        count_col, dl_col = st.columns([8, 2])
        with count_col:
            st.caption(f"{n} survey{'s' if n != 1 else ''}")
        with dl_col:
            st.download_button(
                label="⬇ Download this selection",
                data=excel_buf,
                file_name=f"GLD_{tab_data['id']}_{pd.Timestamp.now().strftime('%Y%m%d')}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                key=f"dl_{tab_data['id']}",
                use_container_width=True
            )

        if len(tab_vars) <= 2:
            st.warning("No data columns found for this tab in the current dataset.")
            continue

        n_data_cols = len(tab_vars) - 3  # country, survey_year, quarter are base cols

        if n_data_cols <= 2:
            data_col_flex = 1
            data_col_width = None
        else:
            data_col_flex = None
            data_col_width = 140

        is_aioe_tab = tab_data["id"] == AIOE_TAB_ID

        col_defs = [
            {
                "field": "country",
                "headerName": "Country",
                "pinned": "left",
                "width": 80,
                "maxWidth": 80,
                "suppressMovable": True,
                "cellStyle": {"fontWeight": "bold", "color": "#003366", "textAlign": "center"}
            },
            {
                "field": "survey_year",
                "headerName": "Year",
                "pinned": "left",
                "width": 80,
                "maxWidth": 80,
                "suppressMovable": True,
                "cellStyle": {"color": "#111111", "textAlign": "center"}
            },
            {
                "field": "quarter",
                "headerName": "Quarter",
                "pinned": "left",
                "width": 80,
                "maxWidth": 80,
                "suppressMovable": True,
                "cellStyle": {"color": "#111111", "textAlign": "center"}
            },
            {
                "field": "harmonization",
                "headerName": "Harmonization",
                "pinned": "left",
                "width": 120,
                "maxWidth": 120,
                "suppressMovable": True,
                "cellStyle": {"color": "#111111", "textAlign": "center"}
            },
        ]

        for group in tab_data["groups"]:
            children = []
            for c in group["cols"]:
                if c["var"] not in tab_df.columns:
                    continue
                child = {
                    "field": c["var"],
                    "headerName": c["def"],
                    "wrapHeaderText": True,
                    "autoHeaderHeight": True,
                    "cellStyle": {"textAlign": "center", "color": "#111111"},
                }

                child["headerTooltip"] = c["var"]
                if c["var"] in CATEGORICAL_TOOLTIPS:
                    child["headerTooltip"] = c["var"] + " | " + CATEGORICAL_TOOLTIPS[c["var"]]

                if is_aioe_tab:
                    child["width"] = AIOE_COL_WIDTHS.get(c["var"], 150)
                elif data_col_flex:
                    child["flex"] = data_col_flex
                else:
                    child["width"] = data_col_width

                children.append(child)

            if children:
                col_defs.append({
                    "headerName": group["label"],
                    "children": children,
                    "marryChildren": True
                })

        gb = GridOptionsBuilder.from_dataframe(tab_df)
        gb.configure_default_column(
            resizable=True,
            sortable=True,
            filter=False,
            wrapHeaderText=True,
            autoHeaderHeight=True,
            minWidth=160,
        )
        gb.configure_grid_options(
            suppressColumnVirtualisation=True,
            groupHeaderHeight=50,
            headerHeight=70,
            rowHeight=35,
            alwaysShowHorizontalScroll=True,
            enableBrowserTooltips=True,
            rowBuffer=20
        )
        grid_options = gb.build()
        grid_options["columnDefs"] = col_defs

        try:
            AgGrid(
                tab_df,
                gridOptions=grid_options,
                height=500,
                fit_columns_on_grid_load=False,
                update_mode=GridUpdateMode.NO_UPDATE,
                allow_unsafe_jscode=False,
                columns_auto_size_mode=ColumnsAutoSizeMode.NO_AUTOSIZE,
                custom_css={
                    ".ag-header-cell-text": {"color": "#000000 !important"},
                    ".ag-header-group-cell-label": {"color": "#000000 !important"},
                    ".ag-header-cell": {"color": "#000000 !important"},
                    ".ag-header-group-cell": {"color": "#000000 !important", "font-weight": "bold !important"},
                    ".ag-header-cell-text": {"color": "#000000 !important", "text-align": "center !important", "width": "100% !important"},
                    ".ag-cell": {"color": "#000000 !important"},
                    ".ag-row": {"color": "#000000 !important"},
                    ".ag-row-even": {"background-color": "#f8f9fb !important", "color": "#000000 !important"},
                    ".ag-row-odd": {"background-color": "#ffffff !important", "color": "#000000 !important"},
                    ".ag-row-hover": {"background-color": "#eef4ff !important"},
                    ".ag-pinned-left-cols-container .ag-cell": {"text-align": "center !important"},
                }
            )
        except Exception:
            st.warning("The table failed to load. Please refresh the page.")
