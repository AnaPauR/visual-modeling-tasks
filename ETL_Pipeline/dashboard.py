import dash
from dash import dcc, html, Input, Output
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import pandas as pd
import numpy as np
from pathlib import Path

# ==================== CONFIGURATION ====================
# Adjust this path according to where your data is located
DATA_PATH = Path('data/processed')

# Theme colors
COLORS = {
    'background': '#f8f9fa',
    'card': '#ffffff',
    'primary': '#3498db',
    'secondary': '#2ecc71',
    'warning': '#f39c12',
    'danger': '#e74c3c',
    'text': '#2c3e50',
    'Residential': '#3498db',
    'Commercial': '#2ecc71',
    'Industrial': '#e74c3c',
    'Governmental': '#f39c12',
}

# ==================== LOAD DATA ====================
def load_data():
    """Loads the cleaned data from ETL"""
    try:
        # Define path from where the dashboard is located
        DATA_PATH = Path('data/processed')  # Searches from the folder where dashboard.py is
        
        # Search for the most recent file
        csv_files = list(DATA_PATH.glob('water_consumption_clean_*.csv'))
        
        if not csv_files:
            raise FileNotFoundError(f"No file found in {DATA_PATH.absolute()}")
        
        latest_file = max(csv_files, key=lambda x: x.stat().st_mtime)
        print(f"✓ Loading data from: {latest_file}")
        
        df = pd.read_csv(latest_file)
        df['fecha'] = pd.to_datetime(df['fecha'])
        
        # Translate column values to English
        df['tipo_usuario'] = df['tipo_usuario'].map({
            'Residencial': 'Residential',
            'Comercial': 'Commercial',
            'Industrial': 'Industrial',
            'Gubernamental': 'Governmental'
        })
        
        df['zona'] = df['zona'].map({
            'Norte': 'North',
            'Sur': 'South',
            'Este': 'East',
            'Oeste': 'West',
            'Centro': 'Center'
        })
        
        df['eficiencia'] = df['eficiencia'].map({
            'Eficiente': 'Efficient',
            'Ineficiente': 'Inefficient'
        })
        
        print(f"✓ Data loaded: {len(df):,} records")
        return df
    
    except Exception as e:
        print(f"❌ Error loading data: {e}")
        print(f"❌ Searching in: {Path('data/processed').absolute()}")
        raise

df = load_data()

# ==================== CALCULATE KPIs ====================
total_consumption = df['consumo_m3'].sum()
total_cost = df['costo_total'].sum()
total_users = df['user_id'].nunique()
total_leaks = df['posible_fuga'].sum()
pct_efficient = (df['eficiencia'] == 'Efficient').sum() / len(df) * 100
average_consumption = df['consumo_m3'].mean()

# ==================== INITIALIZE APP ====================
app = dash.Dash(__name__)
app.title = "Water Consumption Dashboard"

# ==================== DASHBOARD LAYOUT ====================
app.layout = html.Div(style={'backgroundColor': COLORS['background'], 'padding': '20px'}, children=[
    
    # HEADER
    html.Div([
        html.H1(" Water Consumption Dashboard", 
                style={'textAlign': 'center', 'color': COLORS['text'], 'marginBottom': '10px'}),
        html.P("Urban Water Consumption Analysis", 
               style={'textAlign': 'center', 'color': '#7f8c8d', 'fontSize': '18px'}),
        html.Hr(style={'borderTop': '2px solid #3498db'})
    ]),
    
    # FILTERS
    html.Div([
        html.Div([
            html.Label("Filter by User Type:", style={'fontWeight': 'bold', 'marginRight': '10px'}),
            dcc.Dropdown(
                id='filter-tipo-usuario',
                options=[{'label': 'All', 'value': 'All'}] + 
                        [{'label': tipo, 'value': tipo} for tipo in df['tipo_usuario'].unique()],
                value='All',
                style={'width': '250px', 'display': 'inline-block'}
            ),
        ], style={'display': 'inline-block', 'marginRight': '30px'}),
        
        html.Div([
            html.Label("Filter by Zone:", style={'fontWeight': 'bold', 'marginRight': '10px'}),
            dcc.Dropdown(
                id='filter-zona',
                options=[{'label': 'All', 'value': 'All'}] + 
                        [{'label': zona, 'value': zona} for zona in df['zona'].unique()],
                value='All',
                style={'width': '200px', 'display': 'inline-block'}
            ),
        ], style={'display': 'inline-block'}),
    ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px', 
              'marginBottom': '20px', 'boxShadow': '0 2px 4px rgba(0,0,0,0.1)'}),
    
    # MAIN KPIs
    html.Div([
        # KPI 1: Total Consumption
        html.Div([
            html.Div([
                html.H4(" Total Consumption", style={'color': COLORS['text'], 'marginBottom': '10px'}),
                html.H2(id='kpi-consumo', style={'color': COLORS['primary'], 'margin': '0'}),
                html.P("cubic meters", style={'color': '#7f8c8d', 'fontSize': '14px'}),
            ], style={'textAlign': 'center'})
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1', 'marginRight': '10px'}),
        
        # KPI 2: Total Cost
        html.Div([
            html.Div([
                html.H4(" Total Cost", style={'color': COLORS['text'], 'marginBottom': '10px'}),
                html.H2(id='kpi-costo', style={'color': COLORS['secondary'], 'margin': '0'}),
                html.P("Mexican pesos", style={'color': '#7f8c8d', 'fontSize': '14px'}),
            ], style={'textAlign': 'center'})
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1', 'marginRight': '10px'}),
        
        # KPI 3: Users
        html.Div([
            html.Div([
                html.H4(" Users", style={'color': COLORS['text'], 'marginBottom': '10px'}),
                html.H2(id='kpi-usuarios', style={'color': COLORS['warning'], 'margin': '0'}),
                html.P("registered", style={'color': '#7f8c8d', 'fontSize': '14px'}),
            ], style={'textAlign': 'center'})
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1', 'marginRight': '10px'}),
        
        # KPI 4: Leaks
        html.Div([
            html.Div([
                html.H4(" Potential Leaks", style={'color': COLORS['text'], 'marginBottom': '10px'}),
                html.H2(id='kpi-fugas', style={'color': COLORS['danger'], 'margin': '0'}),
                html.P("detected", style={'color': '#7f8c8d', 'fontSize': '14px'}),
            ], style={'textAlign': 'center'})
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1'}),
        
    ], style={'display': 'flex', 'marginBottom': '20px'}),
    
    # ROW 1: MAIN CHARTS
    html.Div([
        # Chart 1: Time Trend
        html.Div([
            dcc.Graph(id='grafico-tendencia')
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1', 'marginRight': '10px'}),
        
        # Chart 2: Consumption by Zone
        html.Div([
            dcc.Graph(id='grafico-zona')
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1'}),
    ], style={'display': 'flex', 'marginBottom': '20px'}),
    
    # ROW 2: DISTRIBUTION AND EFFICIENCY
    html.Div([
        # Chart 3: Distribution by Type
        html.Div([
            dcc.Graph(id='grafico-distribucion')
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1', 'marginRight': '10px'}),
        
        # Chart 4: Efficiency Analysis
        html.Div([
            dcc.Graph(id='grafico-eficiencia')
        ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
                  'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'flex': '1'}),
    ], style={'display': 'flex', 'marginBottom': '20px'}),
    
    # ROW 3: ALERTS TABLE
    html.Div([
        html.H3(" Top 10 Users with Highest Consumption and Potential Leaks", 
                style={'color': COLORS['text'], 'marginBottom': '15px'}),
        html.Div(id='tabla-alertas')
    ], style={'backgroundColor': COLORS['card'], 'padding': '20px', 'borderRadius': '10px',
              'boxShadow': '0 2px 4px rgba(0,0,0,0.1)', 'marginBottom': '20px'}),
    
    # FOOTER
    html.Div([
        html.P(" Dashboard generated with data from ETL pipeline - Apache Airflow", 
               style={'textAlign': 'center', 'color': '#7f8c8d', 'marginTop': '20px'})
    ])
])

# ==================== CALLBACKS (INTERACTIVITY) ====================

@app.callback(
    [Output('kpi-consumo', 'children'),
     Output('kpi-costo', 'children'),
     Output('kpi-usuarios', 'children'),
     Output('kpi-fugas', 'children'),
     Output('grafico-tendencia', 'figure'),
     Output('grafico-zona', 'figure'),
     Output('grafico-distribucion', 'figure'),
     Output('grafico-eficiencia', 'figure'),
     Output('tabla-alertas', 'children')],
    [Input('filter-tipo-usuario', 'value'),
     Input('filter-zona', 'value')]
)
def update_dashboard(user_type, zone):
    """Updates all dashboard components according to filters"""
    
    # Filter data
    df_filtered = df.copy()
    if user_type != 'All':
        df_filtered = df_filtered[df_filtered['tipo_usuario'] == user_type]
    if zone != 'All':
        df_filtered = df_filtered[df_filtered['zona'] == zone]
    
    # Calculate KPIs
    kpi_consumption = f"{df_filtered['consumo_m3'].sum():,.2f}"
    kpi_cost = f"${df_filtered['costo_total'].sum():,.2f}"
    kpi_users = f"{df_filtered['user_id'].nunique():,}"
    kpi_leaks = f"{df_filtered['posible_fuga'].sum():,}"
    
    # CHART 1: Time Trend
    df_temporal = df_filtered.groupby(['fecha', 'tipo_usuario'])['consumo_m3'].mean().reset_index()
    fig_trend = px.line(
        df_temporal, 
        x='fecha', 
        y='consumo_m3', 
        color='tipo_usuario',
        title=' Consumption Trend Over Time',
        labels={'consumo_m3': 'Average Consumption (m³)', 'fecha': 'Date', 'tipo_usuario': 'User Type'},
        color_discrete_map=COLORS
    )
    fig_trend.update_layout(
        plot_bgcolor='white',
        hovermode='x unified',
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    
    # CHART 2: Consumption by Zone
    df_zone = df_filtered.groupby('zona')['consumo_m3'].sum().reset_index().sort_values('consumo_m3', ascending=True)
    fig_zone = px.bar(
        df_zone,
        x='consumo_m3',
        y='zona',
        orientation='h',
        title=' Total Consumption by Geographic Zone',
        labels={'consumo_m3': 'Total Consumption (m³)', 'zona': 'Zone'},
        color='consumo_m3',
        color_continuous_scale='Blues'
    )
    fig_zone.update_layout(plot_bgcolor='white', showlegend=False)
    
    # CHART 3: Distribution by User Type
    df_type = df_filtered.groupby('tipo_usuario').agg({
        'consumo_m3': 'sum',
        'user_id': 'count'
    }).reset_index()
    fig_distribution = px.pie(
        df_type,
        values='consumo_m3',
        names='tipo_usuario',
        title=' Consumption Distribution by User Type',
        color='tipo_usuario',
        color_discrete_map=COLORS,
        hole=0.4
    )
    fig_distribution.update_traces(textposition='inside', textinfo='percent+label')
    
    # CHART 4: Efficiency Analysis
    df_efficiency = df_filtered.groupby('eficiencia').size().reset_index(name='quantity')
    fig_efficiency = px.bar(
        df_efficiency,
        x='eficiencia',
        y='quantity',
        title=' Water Efficiency Analysis',
        labels={'quantity': 'Number of Users', 'eficiencia': 'Efficiency Level'},
        color='eficiencia',
        color_discrete_map={'Efficient': COLORS['secondary'], 'Inefficient': COLORS['danger']}
    )
    fig_efficiency.update_layout(plot_bgcolor='white', showlegend=False)
    
    # TABLE: Top Users with Alerts
    df_alerts = df_filtered.nlargest(10, 'consumo_m3')[
        ['user_id', 'tipo_usuario', 'zona', 'consumo_m3', 'costo_total', 'posible_fuga']
    ].copy()
    df_alerts['consumo_m3'] = df_alerts['consumo_m3'].round(2)
    df_alerts['costo_total'] = df_alerts['costo_total'].round(2)
    df_alerts['posible_fuga'] = df_alerts['posible_fuga'].map({True: ' Yes', False: ' No'})
    
    table = html.Table([
        html.Thead(html.Tr([
            html.Th("User", style={'padding': '10px', 'backgroundColor': '#3498db', 'color': 'white'}),
            html.Th("Type", style={'padding': '10px', 'backgroundColor': '#3498db', 'color': 'white'}),
            html.Th("Zone", style={'padding': '10px', 'backgroundColor': '#3498db', 'color': 'white'}),
            html.Th("Consumption (m³)", style={'padding': '10px', 'backgroundColor': '#3498db', 'color': 'white'}),
            html.Th("Cost ($)", style={'padding': '10px', 'backgroundColor': '#3498db', 'color': 'white'}),
            html.Th("Potential Leak", style={'padding': '10px', 'backgroundColor': '#3498db', 'color': 'white'}),
        ])),
        html.Tbody([
            html.Tr([
                html.Td(row['user_id'], style={'padding': '10px', 'borderBottom': '1px solid #ddd'}),
                html.Td(row['tipo_usuario'], style={'padding': '10px', 'borderBottom': '1px solid #ddd'}),
                html.Td(row['zona'], style={'padding': '10px', 'borderBottom': '1px solid #ddd'}),
                html.Td(f"{row['consumo_m3']:,.2f}", style={'padding': '10px', 'borderBottom': '1px solid #ddd'}),
                html.Td(f"${row['costo_total']:,.2f}", style={'padding': '10px', 'borderBottom': '1px solid #ddd'}),
                html.Td(row['posible_fuga'], style={'padding': '10px', 'borderBottom': '1px solid #ddd'}),
            ]) for _, row in df_alerts.iterrows()
        ])
    ], style={'width': '100%', 'borderCollapse': 'collapse'})
    
    return kpi_consumption, kpi_cost, kpi_users, kpi_leaks, fig_trend, fig_zone, fig_distribution, fig_efficiency, table

# ==================== RUN APP ====================
if __name__ == '__main__':
    print("\n" + "="*60)
    print(" STARTING WATER CONSUMPTION DASHBOARD")
    print("="*60)
    print(f"✓ Data loaded: {len(df):,} records")
    print(f"✓ Period: {df['fecha'].min()} to {df['fecha'].max()}")
    print(f"✓ Access dashboard at: http://localhost:8050")
    print("="*60 + "\n")
    
    app.run(debug=True, host='0.0.0.0', port=8050)