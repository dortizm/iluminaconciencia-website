# views.py

import logging
import os
import pandas as pd
from django.conf import settings
from influxdb_client import InfluxDBClient
import plotly.graph_objs as go
import plotly.express as px
from django.http import JsonResponse, HttpResponse
from django.shortcuts import render
from .models import TessW, Tess4C, LastNightTessW, LastWeekTessW, LastMonthTessW, HistoricalValuesTessW, \
LastNightTess4C, LastWeekTess4C, LastMonthTess4C, HistoricalValuesTess4C
from django.contrib.auth.decorators import login_required
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST
from django.db.models import Q
from django.utils import timezone
from datetime import datetime, timedelta
import pytz
import json    
from rest_framework import viewsets, filters
from rest_framework.response import Response
from .serializers import TessWSerializer, Tess4CSerializer

logger = logging.getLogger(__name__)


def get_moon_data(first_update, last_update):
    """Consulta el brillo lunar en InfluxDB y devuelve fechas en hora chilena."""
    empty = pd.DataFrame({"record_time": pd.Series(dtype="datetime64[ns, America/Santiago]"),
                          "brightness": pd.Series(dtype="float64")})
    try:
        url = getattr(settings, "INFLUX_URL", None) or os.environ["INFLUX_URL"]
        token = getattr(settings, "INFLUX_TOKEN", None) or os.environ["INFLUX_TOKEN"]
        org = getattr(settings, "INFLUX_ORG", None) or os.getenv("INFLUX_ORG", "iluminaconciencia")
        start = pd.to_datetime(first_update, utc=True).isoformat()
        # Flux excluye el límite superior; incluir el último instante.
        stop = (pd.to_datetime(last_update, utc=True) + pd.Timedelta(microseconds=1)).isoformat()
        query = f'''
from(bucket: "iluminaconciencia-luna")
  |> range(start: time(v: "{start}"), stop: time(v: "{stop}"))
  |> filter(fn: (r) => r._measurement == "mqtt_consumer")
  |> filter(fn: (r) => r._field == "brightness")
  |> keep(columns: ["_time", "_value"])
  |> group()
  |> sort(columns: ["_time"])
'''
        with InfluxDBClient(url=url, token=token, org=org, timeout=10000) as client:
            tables = client.query_api().query(query=query, org=org)
            rows = [(record.get_time(), record.get_value())
                    for table in tables for record in table.records]
        if not rows:
            return empty
        moon = pd.DataFrame(rows, columns=["record_time", "brightness"])
        moon["record_time"] = pd.to_datetime(moon["record_time"], utc=True).dt.tz_convert("America/Santiago")
        moon["brightness"] = pd.to_numeric(moon["brightness"], errors="coerce")
        return moon.dropna().sort_values("record_time")
    except Exception:
        logger.exception("No fue posible consultar el brillo lunar en InfluxDB")
        return empty


class tessw_view_set(viewsets.ReadOnlyModelViewSet):

    queryset = TessW.objects.all()
    serializer_class = TessWSerializer

    filter_backends = [
        filters.SearchFilter,
        filters.OrderingFilter
    ]

    search_fields = ['name', 'commune', 'region']

    ordering_fields = [
        'last_update',
        'median_magnitude'
    ]

    ordering = ['name']

    def list(self, request, *args, **kwargs):

        # ============================================
        # 1. OBTENER INSTRUMENTOS ACTIVOS
        # ============================================

        tessw = TessW.objects.all()
        tess4c = Tess4C.objects.all()

        # ============================================
        # 2. FILTRAR POR BÚSQUEDA
        # ============================================

        search = request.query_params.get(
            'search', ''
        ).strip()

        if search:
            # Todos los términos deben coincidir,
            # pero pueden estar en campos diferentes.
            for term in search.split():
                condition = (
                    Q(name__icontains=term) |
                    Q(commune__icontains=term) |
                    Q(region__icontains=term)
                )

                tessw = tessw.filter(condition)
                tess4c = tess4c.filter(condition)

        # ============================================
        # 3. COMBINAR AMBOS MODELOS
        # ============================================

        instruments = list(tessw) + list(tess4c)

        # ============================================
        # 4. ORDENAMIENTO
        # ============================================

        ordering = request.query_params.get(
            'ordering', 'name'
        )

        descending = ordering.startswith('-')
        field = ordering.lstrip('-')

        allowed_fields = [
            'name',
            'last_update',
            'median_magnitude'
        ]

        if field not in allowed_fields:
            field = 'name'
            descending = False

        def sort_key(obj):
            value = getattr(obj, field, None)

            if field == 'name':
                return (value or '').casefold()

            return value

        # Ordenamiento estable por valor.
        # Se mantienen los nulos al final.
        non_null = [
            obj for obj in instruments
            if getattr(obj, field, None) is not None
        ]

        null_values = [
            obj for obj in instruments
            if getattr(obj, field, None) is None
        ]

        non_null.sort(
            key=sort_key,
            reverse=descending
        )

        instruments = non_null + null_values

        # ============================================
        # 5. SERIALIZACIÓN
        # ============================================

        data = []

        for instrument in instruments:

            if isinstance(instrument, Tess4C):
                serializer = Tess4CSerializer(
                    instrument,
                    context={'request': request}
                )

            else:
                serializer = TessWSerializer(
                    instrument,
                    context={'request': request}
                )

            data.append(serializer.data)

        # ============================================
        # 6. PAGINACIÓN
        # ============================================

        page = self.paginate_queryset(data)

        if page is not None:
            return self.get_paginated_response(page)

        return Response(data)


def tessw(request, id):
    # Se abre el archivo con los datos y se cargan en un dataframe
    tessw = TessW.objects.get(id=id)
    # Mapeo de colores para cada clima
    color_discrete_map = {
    "Cubierto": 'rgb(14,14,117)',
    "Despejado": 'rgb(18,127,16)',
    "Nublado": 'rgb(220,53,69)'
    }
    if LastNightTessW.objects.filter(tess=tessw).count() > 0:
        new_timezone = pytz.timezone('America/Santiago')
        first_update=LastNightTessW.objects.filter(tess=tessw).order_by('record_time').first().record_time
        last_update=LastNightTessW.objects.filter(tess=tessw).order_by('record_time').last().record_time
        df_cont_lum_last_night = pd.DataFrame(list(LastNightTessW.objects.filter(tess=tessw).order_by('record_time').values('record_time','magnitude','weather')))
        moon_last_night = get_moon_data(first_update, last_update)
        df_cont_lum_last_night["record_time_x"] = pd.to_datetime(df_cont_lum_last_night["record_time"], utc=True).dt.tz_convert(new_timezone)
    else:
        last_update=''
        df_cont_lum_last_night = pd.DataFrame({'record_time_x' : [],'magnitude' : [],'weather' : [],'brightness':[]})
        moon_last_night = pd.DataFrame(columns=["record_time", "brightness"])

    #Dibujo de gráficos de lineas

    fig_last_night_magnitude = go.Figure()

    fig_last_night_magnitude = px.scatter(df_cont_lum_last_night[df_cont_lum_last_night.weather.isin(["Nublado","Cubierto","Despejado"])], x="record_time_x", y="magnitude", color="weather",color_discrete_map=color_discrete_map,
                 labels={
                     "record_time_x": "Hora",
                     "magnitude": "Brillo del cielo (mag/arcsec^2)",
                     "weather": "Clima del cielo"
                 },
                title="Magnitud Fotometro desde 18:00 hrs del día anterior a 08:00 hrs del día actual")

    # Agregar un gráfico de líneas para Variable 2 en el segundo eje Y
    fig_last_night_magnitude.add_trace(go.Scatter(x=moon_last_night['record_time'], y=moon_last_night['brightness'], mode='lines', connectgaps=False, name='Ciclo lunar', yaxis='y2',marker_color='rgba(213, 169, 64, 1)'))

    # Configurar los ejes Y
    fig_last_night_magnitude.update_layout(
        yaxis=dict(title='Brillo del cielo (mag/arcsec^2)', titlefont=dict(color='#150e3c'), tickfont=dict(color='#150e3c')),
        yaxis2=dict(titlefont=dict(color='#d5a940'), tickfont=dict(color='#d5a940'),
                    overlaying='y', side='right')
    )

    # Renderizar el gráfico en una plantilla HTML
    plot_div_last_night_magnitude = fig_last_night_magnitude.to_html(full_html=False)


    # Se cargan los datos desde la BD en un dataframe
    if LastWeekTessW.objects.filter(tess=tessw).count() > 0:
        new_timezone = pytz.timezone('America/Santiago')
        first_update=LastWeekTessW.objects.filter(tess=tessw).order_by('record_time').first().record_time
        last_update=LastWeekTessW.objects.filter(tess=tessw).order_by('record_time').last().record_time
        df_cont_lum_last_week = pd.DataFrame(list(LastWeekTessW.objects.filter(tess=tessw).order_by('record_time').values('record_time','magnitude','weather')))
        moon_last_week = get_moon_data(first_update, last_update)
        df_cont_lum_last_week["record_time_x"] = pd.to_datetime(df_cont_lum_last_week["record_time"], utc=True).dt.tz_convert(new_timezone)
    else:
        df_cont_lum_last_week = pd.DataFrame({'record_time_x':[],'magnitude' : [],'weather' : [],'brightness' : []})
        moon_last_week = pd.DataFrame(columns=["record_time", "brightness"])
    
    #Dibujo de gráficos de lineas

    fig_last_week_magnitud = go.Figure()
    
    fig_last_week_magnitud = px.scatter(df_cont_lum_last_week[df_cont_lum_last_week.weather.isin(["Nublado","Cubierto","Despejado"])], x="record_time_x", y="magnitude", color="weather",color_discrete_map=color_discrete_map,
                 labels={
                     "record_time_x": "Fecha",
                     "magnitude": "Brillo del cielo (mag/arcsec^2)",
                     "weather": "Clima"
                 },
                title="Magnitud del Fotómetro en los ultimos 7 días")

    # Agregar un gráfico de líneas para Variable 2 en el segundo eje Y
    fig_last_week_magnitud.add_trace(go.Scatter(x=moon_last_week['record_time'], y=moon_last_week['brightness'], mode='lines', connectgaps=False, name='Ciclo lunar', yaxis='y2',marker_color='rgba(213, 169, 64, 1)'))

    # Configurar los ejes Y
    fig_last_week_magnitud.update_layout(
        yaxis=dict(title='Brillo del cielo (mag/arcsec^2)', titlefont=dict(color='#150e3c'), tickfont=dict(color='#150e3c')),
        yaxis2=dict(titlefont=dict(color='#d5a940'), tickfont=dict(color='#d5a940'),
                    overlaying='y', side='right')
    )

    # Renderizar el gráfico en una plantilla HTML
    plot_div_last_week_magnitude = fig_last_week_magnitud.to_html(full_html=False)

    # Se cargan los datos desde la BD en un dataframe
    if LastMonthTessW.objects.filter(tess=tessw).count() > 0:
        new_timezone = pytz.timezone('America/Santiago')
        first_update=LastMonthTessW.objects.filter(tess=tessw).order_by('record_time').first().record_time
        last_update=LastMonthTessW.objects.filter(tess=tessw).order_by('record_time').last().record_time
        df_cont_lum_last_month = pd.DataFrame(list(LastMonthTessW.objects.filter(tess=tessw).order_by('record_time').values('record_time','magnitude','weather')))
        moon_last_month = get_moon_data(first_update, last_update)
        df_cont_lum_last_month["record_time_x"] = pd.to_datetime(df_cont_lum_last_month["record_time"], utc=True).dt.tz_convert(new_timezone)
    else:
        df_cont_lum_last_month = pd.DataFrame({'record_time_x':[],'magnitude' : [],'weather' : [],'brightness' : []})
        moon_last_month = pd.DataFrame(columns=["record_time", "brightness"])

    #Dibujo de gráficos de lineas

    fig_last_month_magnitud = go.Figure()

    fig_last_month_magnitud = px.scatter(df_cont_lum_last_month[df_cont_lum_last_month.weather.isin(["Nublado","Cubierto","Despejado"])], x="record_time_x", y="magnitude", color="weather",color_discrete_map=color_discrete_map,
                 labels={
                     "record_time_x": "Fecha",
                     "magnitude": "Brillo del cielo (mag/arcsec^2)",
                     "weather": "Clima"
                 },
                title="Magnitud del Fotómetro en los ultimos 30 días")

    # Agregar un gráfico de líneas para Variable 2 en el segundo eje Y
    fig_last_month_magnitud.add_trace(go.Scatter(x=moon_last_month['record_time'], y=moon_last_month['brightness'], mode='lines', connectgaps=False, name='Ciclo lunar', yaxis='y2',marker_color='rgba(213, 169, 64, 1)'))

    # Configurar los ejes Y
    fig_last_month_magnitud.update_layout(
        yaxis=dict(title='Brillo del cielo (mag/arcsec^2)', titlefont=dict(color='#150e3c'), tickfont=dict(color='#150e3c')),
        yaxis2=dict(titlefont=dict(color='#d5a940'), tickfont=dict(color='#d5a940'),
                    overlaying='y', side='right')
    )

    # Renderizar el gráfico en una plantilla HTML
    plot_div_last_month_magnitude = fig_last_month_magnitud.to_html(full_html=False)

    historical = HistoricalValuesTessW.objects.filter(tess=tessw)

    return render(request, 'tessw.html', {'tessw':tessw, 'last_update':last_update, 'plot_div_last_night_magnitude': plot_div_last_night_magnitude, 'plot_div_last_week_magnitude': plot_div_last_week_magnitude, 'plot_div_last_month_magnitude': plot_div_last_month_magnitude, 'historical':historical})

def tess4c(request, id):
    # Se abre el archivo con los datos y se cargan en un dataframe
    tess4c = Tess4C.objects.get(id=id)
    # Mapeo de colores para cada clima
    color_discrete_map = {
    "Cubierto": 'rgb(14,14,117)',
    "Despejado": 'rgb(18,127,16)',
    "Nublado": 'rgb(220,53,69)'
    }
    if LastNightTess4C.objects.filter(tess=tess4c).count() > 0:
        new_timezone = pytz.timezone('America/Santiago')
        first_update=LastNightTess4C.objects.filter(tess=tess4c).order_by('record_time').first().record_time
        last_update=LastNightTess4C.objects.filter(tess=tess4c).order_by('record_time').last().record_time
        df_cont_lum_last_night = pd.DataFrame(list(LastNightTess4C.objects.filter(tess=tess4c).order_by('record_time').values('record_time','magnitude','weather')))
        moon_last_night = get_moon_data(first_update, last_update)
        df_cont_lum_last_night["record_time_x"] = pd.to_datetime(df_cont_lum_last_night["record_time"], utc=True).dt.tz_convert(new_timezone)
    else:
        last_update=''
        df_cont_lum_last_night = pd.DataFrame({'record_time_x' : [],'magnitude' : [],'weather' : [],'brightness':[]})
        moon_last_night = pd.DataFrame(columns=["record_time", "brightness"])

    #Dibujo de gráficos de lineas

    fig_last_night_magnitude = go.Figure()

    fig_last_night_magnitude = px.scatter(df_cont_lum_last_night[df_cont_lum_last_night.weather.isin(["Nublado","Cubierto","Despejado"])], x="record_time_x", y="magnitude", color="weather",color_discrete_map=color_discrete_map,
                 labels={
                     "record_time_x": "Hora",
                     "magnitude": "Brillo del cielo (mag/arcsec^2)",
                     "weather": "Clima del cielo"
                 },
                title="Magnitud Fotometro desde 18:00 hrs del día anterior a 08:00 hrs del día actual")

    # Agregar un gráfico de líneas para Variable 2 en el segundo eje Y
    fig_last_night_magnitude.add_trace(go.Scatter(x=moon_last_night['record_time'], y=moon_last_night['brightness'], mode='lines', connectgaps=False, name='Ciclo lunar', yaxis='y2',marker_color='rgba(213, 169, 64, 1)'))

    # Configurar los ejes Y
    fig_last_night_magnitude.update_layout(
        yaxis=dict(title='Brillo del cielo (mag/arcsec^2)', titlefont=dict(color='#150e3c'), tickfont=dict(color='#150e3c')),
        yaxis2=dict(titlefont=dict(color='#d5a940'), tickfont=dict(color='#d5a940'),
                    overlaying='y', side='right')
    )

    # Renderizar el gráfico en una plantilla HTML
    plot_div_last_night_magnitude = fig_last_night_magnitude.to_html(full_html=False)


    # Se cargan los datos desde la BD en un dataframe
    if LastWeekTess4C.objects.filter(tess=tess4c).count() > 0:
        new_timezone = pytz.timezone('America/Santiago')
        first_update=LastWeekTess4C.objects.filter(tess=tess4c).order_by('record_time').first().record_time
        last_update=LastWeekTess4C.objects.filter(tess=tess4c).order_by('record_time').last().record_time
        df_cont_lum_last_week = pd.DataFrame(list(LastWeekTess4C.objects.filter(tess=tess4c).order_by('record_time').values('record_time','magnitude','weather')))
        moon_last_week = get_moon_data(first_update, last_update)
        df_cont_lum_last_week["record_time_x"] = pd.to_datetime(df_cont_lum_last_week["record_time"], utc=True).dt.tz_convert(new_timezone)
    else:
        df_cont_lum_last_week = pd.DataFrame({'record_time_x':[],'magnitude' : [],'weather' : [],'brightness' : []})
        moon_last_week = pd.DataFrame(columns=["record_time", "brightness"])
    
    #Dibujo de gráficos de lineas

    fig_last_week_magnitud = go.Figure()
    
    fig_last_week_magnitud = px.scatter(df_cont_lum_last_week[df_cont_lum_last_week.weather.isin(["Nublado","Cubierto","Despejado"])], x="record_time_x", y="magnitude", color="weather",color_discrete_map=color_discrete_map,
                 labels={
                     "record_time_x": "Fecha",
                     "magnitude": "Brillo del cielo (mag/arcsec^2)",
                     "weather": "Clima"
                 },
                title="Magnitud del Fotómetro en los ultimos 7 días")

    # Agregar un gráfico de líneas para Variable 2 en el segundo eje Y
    fig_last_week_magnitud.add_trace(go.Scatter(x=moon_last_week['record_time'], y=moon_last_week['brightness'], mode='lines', connectgaps=False, name='Ciclo lunar', yaxis='y2',marker_color='rgba(213, 169, 64, 1)'))

    # Configurar los ejes Y
    fig_last_week_magnitud.update_layout(
        yaxis=dict(title='Brillo del cielo (mag/arcsec^2)', titlefont=dict(color='#150e3c'), tickfont=dict(color='#150e3c')),
        yaxis2=dict(titlefont=dict(color='#d5a940'), tickfont=dict(color='#d5a940'),
                    overlaying='y', side='right')
    )

    # Renderizar el gráfico en una plantilla HTML
    plot_div_last_week_magnitude = fig_last_week_magnitud.to_html(full_html=False)



    # Se cargan los datos desde la BD en un dataframe
    if LastMonthTess4C.objects.filter(tess=tess4c).count() > 0:
        new_timezone = pytz.timezone('America/Santiago')
        first_update=LastMonthTess4C.objects.filter(tess=tess4c).order_by('record_time').first().record_time
        last_update=LastMonthTess4C.objects.filter(tess=tess4c).order_by('record_time').last().record_time
        df_cont_lum_last_month = pd.DataFrame(list(LastMonthTess4C.objects.filter(tess=tess4c).order_by('record_time').values('record_time','magnitude','weather')))
        moon_last_month = get_moon_data(first_update, last_update)
        df_cont_lum_last_month["record_time_x"] = pd.to_datetime(df_cont_lum_last_month["record_time"], utc=True).dt.tz_convert(new_timezone)
    else:
        df_cont_lum_last_month = pd.DataFrame({'record_time_x':[],'magnitude' : [],'weather' : [],'brightness' : []})
        moon_last_month = pd.DataFrame(columns=["record_time", "brightness"])
    
    #Dibujo de gráficos de lineas

    fig_last_month_magnitud = go.Figure()
    
    fig_last_month_magnitud = px.scatter(df_cont_lum_last_month[df_cont_lum_last_month.weather.isin(["Nublado","Cubierto","Despejado"])], x="record_time_x", y="magnitude", color="weather",color_discrete_map=color_discrete_map,
                 labels={
                     "record_time_x": "Fecha",
                     "magnitude": "Brillo del cielo (mag/arcsec^2)",
                     "weather": "Clima"
                 },
                title="Magnitud del Fotómetro en los ultimos 30 días")

    # Agregar un gráfico de líneas para Variable 2 en el segundo eje Y
    fig_last_month_magnitud.add_trace(go.Scatter(x=moon_last_month['record_time'], y=moon_last_month['brightness'], mode='lines', connectgaps=False, name='Ciclo lunar', yaxis='y2',marker_color='rgba(213, 169, 64, 1)'))

    # Configurar los ejes Y
    fig_last_month_magnitud.update_layout(
        yaxis=dict(title='Brillo del cielo (mag/arcsec^2)', titlefont=dict(color='#150e3c'), tickfont=dict(color='#150e3c')),
        yaxis2=dict(titlefont=dict(color='#d5a940'), tickfont=dict(color='#d5a940'),
                    overlaying='y', side='right')
    )

    # Renderizar el gráfico en una plantilla HTML
    plot_div_last_month_magnitude = fig_last_month_magnitud.to_html(full_html=False)

    historical = HistoricalValuesTess4C.objects.filter(tess=tess4c)
    
    return render(request, 'tessw.html', {'tessw':tess4c, 'last_update':last_update, 'plot_div_last_night_magnitude': plot_div_last_night_magnitude, 'plot_div_last_week_magnitude': plot_div_last_week_magnitude, 'plot_div_last_month_magnitude': plot_div_last_month_magnitude, 'historical':historical})


@csrf_exempt
@require_POST
def set_tess_w_state(request):
    data={'result':'Error'}
    if request.method == 'POST':
        tessw_id = request.POST['tessw_id']
        status = request.POST['status']
        tessw=TessW.objects.get(id=tessw_id)
        tessw.status=int(status)
        if status == '0':
            last_update = request.POST['last_update']
            last_frequency = request.POST['frequency']
            last_magnitude = request.POST['magnitude']
            last_ambient_temperature = request.POST['ambient_temperature']
            last_sky_temperature = request.POST['sky_temperature']
            tessw.last_update=last_update
            active=True
        else:
            last_frequency=None
            last_magnitude=None
            last_ambient_temperature=None
            last_sky_temperature=None
            active=False
        tessw.last_frequency=last_frequency
        tessw.last_magnitude=last_magnitude
        tessw.last_ambient_temperature=last_ambient_temperature
        tessw.last_sky_temperature=last_sky_temperature
        tessw.active=active
        tessw.save()
        data={'result':'OK','status':status}
    return HttpResponse(json.dumps(data), content_type="application/json")

@csrf_exempt
@require_POST
def set_tess_4c_state(request):
    data={'result':'Error'}
    if request.method == 'POST':
        tess4c_id = request.POST['tess4c_id']
        status = request.POST['status']
        tess4c=Tess4C.objects.get(id=tess4c_id)
        tess4c.status=int(status)
        if status == '0':
            last_update = request.POST['last_update']
            last_frequency = request.POST['frequency']
            last_magnitude = request.POST['magnitude']
            last_frequency_f2 = request.POST['f2_frequency']
            last_magnitude_f2 = request.POST['f2_magnitude']
            last_frequency_f3 = request.POST['f3_frequency']
            last_magnitude_f3 = request.POST['f3_magnitude']
            last_frequency_f4 = request.POST['f4_frequency']
            last_magnitude_f4 = request.POST['f4_magnitude']
            last_ambient_temperature = request.POST['ambient_temperature']
            last_sky_temperature = request.POST['sky_temperature']
            tess4c.last_update=last_update
            active=True
        else:
            last_frequency=None
            last_magnitude=None
            last_frequency_f2 = None
            last_magnitude_f2 = None
            last_frequency_f3 = None
            last_magnitude_f3 = None
            last_frequency_f4 = None
            last_magnitude_f4 = None
            last_ambient_temperature=None
            last_sky_temperature=None
            active=False
        tess4c.last_frequency=last_frequency
        tess4c.last_magnitude=last_magnitude
        tess4c.last_frequency_f2=last_frequency_f2
        tess4c.last_magnitude_f2=last_magnitude_f2
        tess4c.last_frequency_f3=last_frequency_f3
        tess4c.last_magnitude_f3=last_magnitude_f3
        tess4c.last_frequency_f4=last_frequency_f4
        tess4c.last_magnitude_f4=last_magnitude_f4
        tess4c.last_ambient_temperature=last_ambient_temperature
        tess4c.last_sky_temperature=last_sky_temperature
        tess4c.active=active
        tess4c.save()
        data={'result':'OK','status':status}
    return HttpResponse(json.dumps(data), content_type="application/json")
