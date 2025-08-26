import { Injectable } from '@angular/core';
import { HttpClient, HttpRequest, HttpEvent } from '@angular/common/http';
import { Observable } from 'rxjs';
import { Trade } from '../models/trade.model';

@Injectable({
  providedIn: 'root'
})
export class FileUploadService {
  private baseUrl = 'http://localhost:8081';
  private baseUrl1 = '';
  

  constructor(private http: HttpClient) { }

  upload(file: File): Observable<HttpEvent<any>> {
    const formData: FormData = new FormData();
    this.baseUrl1 = 'http://localhost:9001/api/trades/upload';
    formData.append('file', file);

    const req = new HttpRequest('POST', `${this.baseUrl1}`, formData, {
      reportProgress: true,
      responseType: 'json'
    });

    return this.http.request(req);
  }

  getFiles(): Observable<any> {
    return this.http.get(`${this.baseUrl}/files`);
  }
  //getAllRecords(){
   // return this.http.get(`${this.baseUrl}/records`);
//  }
 // getUserList(): Observable<User[]> {
   // return this.httpClient.get<User[]>(`${this.basUrl}`);
// }
  getAllRecords(): Observable<Trade[]> {
    return this.http.get<Trade[]>('${this.baseUrl}/records');
  }
}