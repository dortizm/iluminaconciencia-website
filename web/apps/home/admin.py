from django.contrib import admin
from import_export.admin import ImportExportModelAdmin
from .models import Noticia, Multimedia, Galeria, Solicitud, Articulo

class ArticuloAdmin(ImportExportModelAdmin):
    list_display = ('titulo','fecha','archivo')

class NoticiaAdmin(ImportExportModelAdmin):
    list_display = ('titulo','fecha','resumen', 'mostrar')

class MultimediaAdmin(ImportExportModelAdmin):
    list_display = ('titulo','linkcode', 'mostrar', 'orden')

class GaleriaAdmin(ImportExportModelAdmin):
    fields = ('nombre', 'autor', 'indice', 'imagen_hd','mostrar','mostrar_principal')

class SolicitudAdmin(ImportExportModelAdmin):
    fields = ('nombre', 'apellidos', 'institucion', 'correo_electronico','archivo_csv_luminarias','archivo_imagen_pago')

admin.site.register(Articulo, ArticuloAdmin)
admin.site.register(Noticia, NoticiaAdmin)
admin.site.register(Multimedia, MultimediaAdmin)
admin.site.register(Galeria, GaleriaAdmin)
admin.site.register(Solicitud, SolicitudAdmin)